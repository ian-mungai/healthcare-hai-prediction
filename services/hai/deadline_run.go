//go:build linux

// The in-image deadline entrypoint of a finite job in every finite-job image (installed as /opt/hai/deadline_run).
//
//	HAI_DEADLINE_UTC=<epoch seconds> /opt/hai/deadline_run <command> [argument ...]
//
// It keeps the contract of deadline_run.py (D1 section 5 item 1) and uses only the Go standard library; it is built static
// (CGO_ENABLED=0) by services/lakehouse/polaris_admin/Dockerfile.
//
//  1. A bracketed sample: monotonic M1, wall W0, monotonic M2. A bracket wider than 50 ms is retried up to 10 times and then
//     the program exits 124 without starting the command. E = M1 + (D - S - W0) is the single absolute monotonic expiry;
//     S (2 s) is the admitted host-to-VM clock skew. The monotonic clock is CLOCK_MONOTONIC, which every process shares.
//  2. B = E - S - 1 is the command-start boundary: the command never starts when the monotonic clock is not before B.
//  3. The program starts itself again in a new process group (the relay). The relay rechecks that the monotonic clock is before
//     B immediately before it replaces itself with the command by exec, and exits 124 without running the command otherwise.
//     At E the group gets TERM; at E + K (K = 55 s) it gets KILL; the program then exits 124. Only ESRCH proves a group ended:
//     a denied signal (EPERM) is bounded by a 5 s absence-proof wait and reported on stderr with exit code 123.
//
// The command gets the environment the kernel gave this process, read from /proc/self/environ byte for byte (os.Environ drops a repeated name), without
// the relay's own variable. A command named with a slash is that file; a bare name is looked up in each absolute folder of the environment's first PATH,
// in order, as a shell does (the same rules as services/hai/subreaper_exec.go; services/hai/exec_status_cases.json is the table of statuses that both
// programs pass).
//
// Exit codes: the command's own code (128 + signal when it was killed); 124 on a missed boundary or a deadline stop; 125 when the
// deadline variable or the command is missing or malformed; 126 when the command exists but cannot be executed or the environment cannot be read;
// 127 when no file of that name exists; 123 when a group is not proved ended.
package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

const (
	skew           = 2.0
	killGrace      = 55.0
	bracketLimit   = 0.050
	bracketTries   = 10
	startMargin    = 1.0
	poll           = 20 * time.Millisecond
	reapWait       = 5.0
	timeoutExit    = 124
	usageExit      = 125
	unconfirmed    = 123
	refusedExit    = 126
	notFoundExit   = 127
	relayVariable  = "HAI_DEADLINE_RELAY_B"
	clockMonotonic = 1
)

// mono returns CLOCK_MONOTONIC in seconds; every process of the container reads the same clock.
func clock(clockID uintptr) float64 {
	var ts syscall.Timespec
	if _, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, clockID, uintptr(unsafe.Pointer(&ts)), 0); errno != 0 {
		fmt.Fprintf(os.Stderr, "deadline_run: clock_gettime failed: %v\n", errno)
		os.Exit(usageExit)
	}
	return float64(ts.Sec) + float64(ts.Nsec)/1e9
}

func mono() float64 { return clock(clockMonotonic) }
func wall() float64 { return clock(0) }

// bracketedSample returns (M1, W0) from a sample whose monotonic bracket is at most 50 ms.
func bracketedSample() (float64, float64, bool) {
	for i := 0; i < bracketTries; i++ {
		first := mono()
		wallNow := wall()
		second := mono()
		if second-first <= bracketLimit {
			return first, wallNow, true
		}
	}
	return 0, 0, false
}

func sleep(seconds float64) {
	time.Sleep(time.Duration(seconds * float64(time.Second)))
}

// groupState probes a process group with signal 0: "gone" (ESRCH proves it ended), "alive" or "denied" (EPERM).
func groupState(group int) string {
	switch err := syscall.Kill(-group, 0); err {
	case nil:
		return "alive"
	case syscall.ESRCH:
		return "gone"
	case syscall.EPERM:
		return "denied"
	default:
		return "alive"
	}
}

// signalGroup sends a signal to the group and returns "sent", "gone" (ESRCH) or "denied" (EPERM).
func signalGroup(group int, number syscall.Signal) string {
	switch err := syscall.Kill(-group, number); err {
	case nil:
		return "sent"
	case syscall.ESRCH:
		return "gone"
	case syscall.EPERM:
		return "denied"
	default:
		return "sent"
	}
}

func waitGroupGone(group int, until float64) bool {
	for {
		if groupState(group) == "gone" {
			return true
		}
		if mono() >= until {
			return false
		}
		time.Sleep(poll)
	}
}

func exitCode(status syscall.WaitStatus) int {
	if status.Signaled() {
		return 128 + int(status.Signal())
	}
	return status.ExitStatus()
}

func notProved(group int, what string) int {
	fmt.Fprintf(os.Stderr, "deadline_run: process group %d not proved ended after %s; the launcher removes the container\n", group, what)
	return unconfirmed
}

// environ is the environment the kernel gave this process at execve, entry by entry, repeated names and entries without "=" kept.
func environ() ([]string, error) {
	block, err := os.ReadFile("/proc/self/environ")
	if err != nil {
		return nil, err
	}
	if len(block) == 0 {
		return []string{}, nil
	}
	return strings.Split(strings.TrimSuffix(string(block), "\x00"), "\x00"), nil
}

// readEnviron reads the environment of this process; the tests replace it.
var readEnviron = environ

// relayEnvironment is the environment of the relay process: the one this process was given, byte for byte, and the relay's own variable last.
func relayEnvironment(boundary float64) ([]string, error) {
	given, err := readEnviron()
	if err != nil {
		return nil, err
	}
	return append(given, relayVariable+"="+strconv.FormatFloat(boundary, 'f', -1, 64)), nil
}

// candidates are the files that a command name names, in the order a shell tries them.
func candidates(name string, environment []string) []string {
	if strings.Contains(name, "/") {
		return []string{name}
	}
	if name == "" {
		return nil
	}
	search := ""
	for _, entry := range environment {
		if value, found := strings.CutPrefix(entry, "PATH="); found {
			search = value
			break
		}
	}
	var files []string
	for _, folder := range filepath.SplitList(search) {
		if filepath.IsAbs(folder) {
			files = append(files, filepath.Join(folder, name))
		}
	}
	return files
}

// exists says whether the program path names a file, as execve resolves it (a link is followed): execve answers ENOENT or ENOTDIR for a script or an ELF
// file whose interpreter is missing too, and a shell gives 126 then, not 127.
func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// become replaces this process with the command through execve and returns only when it does not become the command: 127 when no file of the name
// exists (ENOENT or ENOTDIR for every candidate, and no candidate that exists), 126 when any candidate exists and cannot be executed.
func become(command []string, environment []string, execve func(string, []string, []string) error) int {
	status := notFoundExit
	for _, path := range candidates(command[0], environment) {
		if err := execve(path, command, environment); (!errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.ENOTDIR)) || exists(path) {
			status = refusedExit
		}
	}
	return status
}

// withoutRelay is the environment without the relay's own variable, every other entry as given.
func withoutRelay(environment []string) []string {
	kept := make([]string, 0, len(environment))
	for _, entry := range environment {
		if !strings.HasPrefix(entry, relayVariable+"=") {
			kept = append(kept, entry)
		}
	}
	return kept
}

var errMissedBoundary = errors.New("the start boundary is missed")

// relay runs in the new process group: recheck B immediately before every exec, then become the command.
func relay(command []string, boundary float64) int {
	if mono() >= boundary {
		return timeoutExit
	}
	given, err := readEnviron()
	if err != nil {
		fmt.Fprintln(os.Stderr, "deadline_run: the environment of this process could not be read, so it starts nothing")
		return refusedExit
	}
	missed := false
	status := become(command, withoutRelay(given), func(path string, arguments []string, environment []string) error {
		if mono() >= boundary {
			missed = true
			return errMissedBoundary
		}
		return syscall.Exec(path, arguments, environment)
	})
	switch {
	case missed:
		return timeoutExit
	case status == notFoundExit:
		fmt.Fprintf(os.Stderr, "deadline_run: %s not found\n", command[0])
	default:
		fmt.Fprintf(os.Stderr, "deadline_run: %s could not be executed\n", command[0])
	}
	return status
}

func run(command []string, deadline float64) int {
	first, wallNow, ok := bracketedSample()
	if !ok {
		return timeoutExit
	}
	stopAt := first + (deadline - skew - wallNow)
	boundary := stopAt - skew - startMargin
	if mono() >= boundary {
		return timeoutExit
	}
	self, err := os.Executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "deadline_run: cannot find itself: %v\n", err)
		return usageExit
	}
	environment, err := relayEnvironment(boundary)
	if err != nil {
		fmt.Fprintln(os.Stderr, "deadline_run: the environment of this process could not be read, so it starts nothing")
		return refusedExit
	}
	forwarded := make(chan os.Signal, 4)
	signal.Notify(forwarded, syscall.SIGTERM, syscall.SIGINT)
	pid, err := syscall.ForkExec(self, append([]string{self}, command...), &syscall.ProcAttr{
		Env:   environment,
		Files: []uintptr{0, 1, 2},
		Sys:   &syscall.SysProcAttr{Setpgid: true},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "deadline_run: cannot start the command: %v\n", err)
		return usageExit
	}
	var status syscall.WaitStatus
	termed, killed := false, false
	for {
		select {
		case <-forwarded:
			signalGroup(pid, syscall.SIGTERM)
		default:
		}
		done, err := syscall.Wait4(pid, &status, syscall.WNOHANG, nil)
		if err == nil && done == pid {
			break
		}
		now := mono()
		if !termed && now >= stopAt {
			signalGroup(pid, syscall.SIGTERM)
			termed = true
		}
		if !killed && now >= stopAt+killGrace {
			signalGroup(pid, syscall.SIGKILL)
			killed = true
			limit := stopAt + killGrace + reapWait
			reaped := false
			for mono() < limit {
				done, err := syscall.Wait4(pid, &status, syscall.WNOHANG, nil)
				if err == nil && done == pid {
					reaped = true
					break
				}
				time.Sleep(poll)
			}
			if !reaped {
				return notProved(pid, "KILL (the group leader was not reaped)")
			}
			break
		}
		time.Sleep(poll)
	}
	if outcome := signalGroup(pid, syscall.SIGKILL); outcome != "gone" && !waitGroupGone(pid, mono()+reapWait) {
		return notProved(pid, "the final KILL")
	}
	if termed {
		return timeoutExit
	}
	return exitCode(status)
}

func main() {
	if value, relaying := os.LookupEnv(relayVariable); relaying {
		boundary, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(boundary) || math.IsInf(boundary, 0) || len(os.Args) < 2 {
			os.Exit(usageExit)
		}
		os.Exit(relay(os.Args[1:], boundary))
	}
	command := os.Args[1:]
	if len(command) > 0 && command[0] == "--" {
		command = command[1:]
	}
	deadline, err := strconv.ParseFloat(os.Getenv("HAI_DEADLINE_UTC"), 64)
	if err != nil || math.IsNaN(deadline) || math.IsInf(deadline, 0) {
		fmt.Fprintln(os.Stderr, "deadline_run: HAI_DEADLINE_UTC must be epoch seconds")
		os.Exit(usageExit)
	}
	if len(command) == 0 {
		fmt.Fprintln(os.Stderr, "deadline_run: no command")
		os.Exit(usageExit)
	}
	os.Exit(run(command, deadline))
}
