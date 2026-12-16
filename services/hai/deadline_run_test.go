//go:build linux

package main

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
)

// statusCases is the table of services/hai/exec_status_cases.json, which services/hai/subreaper_exec_test.go reads too.
type statusCases struct {
	RealFiles []struct {
		Name    string `json:"name"`
		Program string `json:"program"`
		Status  int    `json:"status"`
	} `json:"real_files"`
	PathSearch struct {
		Environment []string `json:"environment"`
		Name        string   `json:"name"`
		Cases       []struct {
			Name     string            `json:"name"`
			Answers  map[string]string `json:"answers"`
			Executed []string          `json:"executed"`
			Status   int               `json:"status"`
		} `json:"cases"`
		EmptyName struct {
			Executed []string `json:"executed"`
			Status   int      `json:"status"`
		} `json:"empty_name"`
	} `json:"path_search"`
}

func loadStatusCases(t *testing.T) statusCases {
	t.Helper()
	text, err := os.ReadFile("exec_status_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases statusCases
	if err := json.Unmarshal(text, &cases); err != nil {
		t.Fatal(err)
	}
	return cases
}

func statusFixtures(t *testing.T) string {
	t.Helper()
	folder := t.TempDir()
	files := []struct {
		name, content string
		mode          os.FileMode
	}{
		{"not_executable", "synthetic\n", 0o600},
		{"script_without_interpreter", "#!" + folder + "/no_such_interpreter\n", 0o755},
		{"script_below_a_file", "#!" + folder + "/not_executable/interpreter\n", 0o755},
	}
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(folder, f.name), []byte(f.content), f.mode); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(folder, "no_such_file"), filepath.Join(folder, "dangling_link")); err != nil {
		t.Fatal(err)
	}
	return folder
}

// The kernel's own answers, by real execve calls that fail and so return: a missing file is 127, an existing file that cannot be executed is 126.
func TestTheStatusOfACommandThatCannotStartIsTheShells(t *testing.T) {
	folder := statusFixtures(t)
	for _, c := range loadStatusCases(t).RealFiles {
		status := relay([]string{strings.ReplaceAll(c.Program, "{folder}", folder)}, mono()+60)
		if status != c.Status {
			t.Errorf("%s: status %d, want %d", c.Name, status, c.Status)
		}
	}
}

// A bare name is looked up in each absolute folder of the environment's first PATH, in order, as a shell does; fake kernel answers by execve call.
func TestABareCommandIsLookedUpInPathAsAShellDoes(t *testing.T) {
	table := loadStatusCases(t).PathSearch
	errorsByName := map[string]error{"EACCES": syscall.EACCES, "executed": errors.New("executed")}
	for _, c := range table.Cases {
		var executed []string
		status := become([]string{table.Name, "-I"}, table.Environment, func(path string, arguments []string, environment []string) error {
			executed = append(executed, path)
			if answer, ok := c.Answers[path]; ok {
				return errorsByName[answer]
			}
			return syscall.ENOENT
		})
		if status != c.Status || !reflect.DeepEqual(executed, c.Executed) {
			t.Errorf("%s: status %d, executed %v; want %d, %v", c.Name, status, executed, c.Status, c.Executed)
		}
	}
	var executed []string
	status := become([]string{""}, table.Environment, func(path string, arguments []string, environment []string) error {
		executed = append(executed, path)
		return syscall.ENOENT
	})
	if status != table.EmptyName.Status || len(executed) != len(table.EmptyName.Executed) {
		t.Errorf("an empty name: status %d, executed %v", status, executed)
	}
}

func TestOnlyTheRelayVariableIsDroppedAndEveryOtherEntryStaysAsGiven(t *testing.T) {
	given := []string{"A=1", relayVariable + "=2.5", "A=2", "", "NO_EQUALS_SIGN", relayVariable + "_OTHER=x", relayVariable, "EMPTY="}
	want := []string{"A=1", "A=2", "", "NO_EQUALS_SIGN", relayVariable + "_OTHER=x", relayVariable, "EMPTY="}
	if got := withoutRelay(given); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// The environment is read through readEnviron by both processes, never from os.Environ (which drops a repeated name): a reader that answers a repeated
// name, an empty entry and an entry without "=" shows that every entry reaches the relay process and the command as given. These cases run on any system;
// the next one reads the kernel's own block.
func TestTheRelayProcessGetsTheEnvironmentOfThisOneAndItsOwnVariableLast(t *testing.T) {
	given := []string{"REPEATED=first", "EMPTY=", "REPEATED=second", "NO_EQUALS_SIGN", relayVariable + "=stale"}
	readEnviron = func() ([]string, error) { return append([]string(nil), given...), nil }
	t.Cleanup(func() { readEnviron = environ })
	got, err := relayEnvironment(1.5)
	if want := append(append([]string(nil), given...), relayVariable+"=1.5"); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q (%v), want %q", got, err, want)
	}
	readEnviron = func() ([]string, error) { return nil, syscall.EACCES }
	if got, err := relayEnvironment(1.5); err == nil || got != nil {
		t.Fatalf("an unreadable environment gave %q, %v", got, err)
	}
	if status := relay([]string{"/nonexistent/program"}, mono()+60); status != refusedExit {
		t.Fatalf("an unreadable environment: status %d, want %d, and nothing started", status, refusedExit)
	}
}

func TestTheCommandGetsTheEnvironmentOfTheReaderWithoutTheRelayVariable(t *testing.T) {
	sent := []string{"REPEATED=first", "EMPTY=", "REPEATED=second", "NO_EQUALS_SIGN", relayVariable + "=1.5", "FAKE_ENVIRON_CASE=1"}
	if os.Getenv("FAKE_ENVIRON_CASE") == "1" {
		readEnviron = func() ([]string, error) { return sent, nil }
		os.Exit(relay([]string{"/usr/bin/env"}, mono()+60))
	}
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	program := []string{os.Args[0], "-test.run=^TestTheCommandGetsTheEnvironmentOfTheReaderWithoutTheRelayVariable$"}
	pid, err := syscall.ForkExec(program[0], program, &syscall.ProcAttr{Env: []string{"FAKE_ENVIRON_CASE=1"}, Files: []uintptr{0, write.Fd(), 2}})
	write.Close()
	if err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(read)
	var status syscall.WaitStatus
	if _, waitErr := syscall.Wait4(pid, &status, 0, nil); waitErr != nil || err != nil {
		t.Fatalf("wait %v, read %v", waitErr, err)
	}
	want := []string{"REPEATED=first", "EMPTY=", "REPEATED=second", "NO_EQUALS_SIGN", "FAKE_ENVIRON_CASE=1"}
	if got := strings.Split(strings.TrimSuffix(string(received), "\n"), "\n"); status.ExitStatus() != 0 || !reflect.DeepEqual(got, want) {
		t.Fatalf("status %d, env printed %q, want %q", status.ExitStatus(), got, want)
	}
}

// The command gets the environment the kernel gave the relay, byte for byte, without the relay's own variable: os.Environ drops a repeated name, so the
// case starts this test program again with a raw environment (syscall.ForkExec passes it as given), which becomes /usr/bin/env through relay, and reads
// what env prints.
func TestTheCommandGetsTheEnvironmentTheKernelGaveTheRelay(t *testing.T) {
	if os.Getenv("DEADLINE_RUN_RELAY_CASE") == "1" {
		os.Exit(relay([]string{"/usr/bin/env"}, mono()+60))
	}
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	sent := []string{"DEADLINE_RUN_RELAY_CASE=1", relayVariable + "=1.5", "REPEATED=first", "EMPTY=", "REPEATED=second", "NO_EQUALS_SIGN"}
	program := []string{os.Args[0], "-test.run=^TestTheCommandGetsTheEnvironmentTheKernelGaveTheRelay$"}
	pid, err := syscall.ForkExec(program[0], program, &syscall.ProcAttr{Env: sent, Files: []uintptr{0, write.Fd(), 2}})
	write.Close()
	if err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(read)
	var status syscall.WaitStatus
	if _, waitErr := syscall.Wait4(pid, &status, 0, nil); waitErr != nil || err != nil {
		t.Fatalf("wait %v, read %v", waitErr, err)
	}
	want := []string{"DEADLINE_RUN_RELAY_CASE=1", "REPEATED=first", "EMPTY=", "REPEATED=second", "NO_EQUALS_SIGN"}
	if got := strings.Split(strings.TrimSuffix(string(received), "\n"), "\n"); status.ExitStatus() != 0 || !reflect.DeepEqual(got, want) {
		t.Fatalf("status %d, env printed %q, want %q", status.ExitStatus(), got, want)
	}
}
