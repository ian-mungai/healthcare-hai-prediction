//go:build linux

// The program that starts the step program of a job container as a child subreaper (installed as /opt/hai/subreaper_exec).
//
//	/opt/hai/subreaper_exec <program> [argument ...]
//
// It marks itself a child subreaper (prctl(2) PR_SET_CHILD_SUBREAPER), checks the result and then replaces itself with the program by execve, with the
// same arguments and environment. The attribute survives execve, so the program (services/hai/task_step.py) is the subreaper of every process it
// starts: a process whose parent ends is re-parented to it, never to PID 1. It does nothing else and starts no shell. It uses only the Go standard
// library and is built static (CGO_ENABLED=0) with deadline_run in each image that holds the step program or the deadline entrypoint.
//
// The environment is the one the kernel gave this process, read from /proc/self/environ byte for byte (os.Environ drops a repeated name). A program
// named with a slash is that file; a bare name is looked up in each absolute folder of the environment's first PATH, in order, as a shell does.
//
// Exit codes, only when it does not become the program: 125 when no program is named; 126 when the kernel refuses the attribute, the environment cannot
// be read or the program exists but cannot be executed (an executable script whose interpreter is missing included: the kernel answers ENOENT then, and
// the file is looked up to tell it from a missing program); 127 when no file of that name exists.
package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const (
	prSetChildSubreaper = 36 // linux/prctl.h
	usageExit           = 125
	refusedExit         = 126
	notFoundExit        = 127
)

func setChildSubreaper() error {
	if _, _, errno := syscall.RawSyscall6(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0, 0, 0, 0); errno != 0 {
		return errno
	}
	return nil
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

// candidates are the files that a program name names, in the order a shell tries them.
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

// run sets the attribute through subreaper, then replaces the process with the program through execve. It returns only when it does not become the
// program, with the exit code.
func run(arguments []string, environment func() ([]string, error), subreaper func() error, execve func(string, []string, []string) error) int {
	if len(arguments) == 0 {
		fmt.Fprintln(os.Stderr, "subreaper_exec: no program")
		return usageExit
	}
	if subreaper() != nil {
		fmt.Fprintln(os.Stderr, "subreaper_exec: the kernel refused to make this process a child subreaper, so it starts nothing")
		return refusedExit
	}
	given, err := environment()
	if err != nil {
		fmt.Fprintln(os.Stderr, "subreaper_exec: the environment of this process could not be read, so it starts nothing")
		return refusedExit
	}
	status := notFoundExit
	for _, path := range candidates(arguments[0], given) {
		if err := execve(path, arguments, given); (!errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.ENOTDIR)) || exists(path) {
			status = refusedExit
		}
	}
	if status == notFoundExit {
		fmt.Fprintln(os.Stderr, "subreaper_exec: the program is not found")
	} else {
		fmt.Fprintln(os.Stderr, "subreaper_exec: the program could not be executed")
	}
	return status
}

func main() {
	os.Exit(run(os.Args[1:], environ, setChildSubreaper, syscall.Exec))
}
