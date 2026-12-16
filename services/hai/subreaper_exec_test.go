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

// call records what run asked of the kernel, in order.
type call struct {
	name        string
	path        string
	arguments   []string
	environment []string
}

// kernel answers each execve of a path with the error in answers (ENOENT for a path it does not name): an execve that succeeds never returns, so a fake
// one that "succeeds" returns errExecuted and the case reads the call record.
type kernel struct {
	calls   []call
	refuse  error
	answers map[string]error
}

var errExecuted = errors.New("executed")

func (k *kernel) subreaper() error {
	k.calls = append(k.calls, call{name: "subreaper"})
	return k.refuse
}

func (k *kernel) execve(path string, arguments []string, environment []string) error {
	k.calls = append(k.calls, call{name: "execve", path: path, arguments: arguments, environment: environment})
	if answer, ok := k.answers[path]; ok {
		return answer
	}
	return syscall.ENOENT
}

func (k *kernel) executed() []string {
	var paths []string
	for _, c := range k.calls {
		if c.name == "execve" {
			paths = append(paths, c.path)
		}
	}
	return paths
}

func given(environment ...string) func() ([]string, error) {
	return func() ([]string, error) { return environment, nil }
}

func TestTheProgramIsExecutedWithItsArgumentsAndEnvironmentUnchangedAfterTheSubreaperIsSet(t *testing.T) {
	path := "/opt/venv/bin/python"
	arguments := []string{path, "-I", "/opt/hai/task_step.py", "layer", "--", "a b", "$RUN_ID", ""}
	environment := []string{"RUN_ID=run_0a1b2c3d", "EMPTY=", "SPACED=two words", "RUN_ID=second", "NO_EQUALS_SIGN"}
	k := &kernel{answers: map[string]error{path: errExecuted}}
	status := run(append([]string(nil), arguments...), given(append([]string(nil), environment...)...), k.subreaper, k.execve)
	want := []call{{name: "subreaper"}, {name: "execve", path: path, arguments: arguments, environment: environment}}
	if !reflect.DeepEqual(k.calls, want) {
		t.Fatalf("calls %#v, want %#v (status %d)", k.calls, want, status)
	}
}

func TestARefusedSubreaperStartsNothing(t *testing.T) {
	for _, refusal := range []error{syscall.EPERM, syscall.EINVAL} {
		k := &kernel{refuse: refusal}
		status := run([]string{"/opt/venv/bin/python"}, given("A=1"), k.subreaper, k.execve)
		if status != refusedExit || len(k.calls) != 1 || k.calls[0].name != "subreaper" {
			t.Fatalf("%v: status %d, calls %#v: the program must not start without the subreaper", refusal, status, k.calls)
		}
	}
}

func TestAnEnvironmentThatCannotBeReadStartsNothing(t *testing.T) {
	k := &kernel{}
	unreadable := func() ([]string, error) { return nil, syscall.EACCES }
	if status := run([]string{"/opt/venv/bin/python"}, unreadable, k.subreaper, k.execve); status != refusedExit || len(k.executed()) != 0 {
		t.Fatalf("status %d, calls %#v", status, k.calls)
	}
}

func TestNoProgramIsAUsageErrorAndSetsNothing(t *testing.T) {
	k := &kernel{}
	if status := run(nil, given("A=1"), k.subreaper, k.execve); status != usageExit || len(k.calls) != 0 {
		t.Fatalf("status %d, calls %#v", status, k.calls)
	}
}

// statusCases is the table of services/hai/exec_status_cases.json, which services/hai/deadline_run_test.go reads too.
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
func TestTheStatusOfAProgramThatCannotStartIsTheShells(t *testing.T) {
	folder := statusFixtures(t)
	for _, c := range loadStatusCases(t).RealFiles {
		status := run([]string{strings.ReplaceAll(c.Program, "{folder}", folder)}, given("A=1"), func() error { return nil }, syscall.Exec)
		if status != c.Status {
			t.Errorf("%s: status %d, want %d", c.Name, status, c.Status)
		}
	}
}

// A bare name is looked up in each absolute folder of the environment's first PATH, in order, as a shell does: the first file that executes wins, and
// when none does the status is 126 if any of them exists and 127 if none does.
func TestABareNameIsLookedUpInPathAsAShellDoes(t *testing.T) {
	table := loadStatusCases(t).PathSearch
	errorsByName := map[string]error{"EACCES": syscall.EACCES, "executed": errExecuted}
	for _, c := range table.Cases {
		answers := map[string]error{}
		for path, name := range c.Answers {
			answers[path] = errorsByName[name]
		}
		k := &kernel{answers: answers}
		status := run([]string{table.Name, "-I"}, given(table.Environment...), k.subreaper, k.execve)
		if status != c.Status || !reflect.DeepEqual(k.executed(), c.Executed) {
			t.Errorf("%s: status %d, executed %v; want %d, %v", c.Name, status, k.executed(), c.Status, c.Executed)
		}
	}
	k := &kernel{}
	if status := run([]string{""}, given(table.Environment...), k.subreaper, k.execve); status != table.EmptyName.Status || len(k.executed()) != len(table.EmptyName.Executed) {
		t.Errorf("an empty name: status %d, executed %v", status, k.executed())
	}
}

// The helper hands on the environment the kernel gave it, byte for byte: os.Environ drops a repeated name, so the case starts this test program again
// with a raw environment (syscall.ForkExec passes it as given) and compares what environ reads there.
func TestTheEnvironmentIsReadAsTheKernelGaveIt(t *testing.T) {
	if os.Getenv("SUBREAPER_EXEC_ENVIRON_CASE") == "1" {
		environment, err := environ()
		if err != nil {
			os.Exit(3)
		}
		os.Stdout.WriteString(strings.Join(environment, "\x00"))
		os.Exit(0)
	}
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	sent := []string{"SUBREAPER_EXEC_ENVIRON_CASE=1", "REPEATED=first", "EMPTY=", "REPEATED=second", "NO_EQUALS_SIGN", ""}
	program := []string{os.Args[0], "-test.run=^TestTheEnvironmentIsReadAsTheKernelGaveIt$"}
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
	if status.ExitStatus() != 0 || string(received) != strings.Join(sent, "\x00") {
		t.Fatalf("status %d, read %q, want %q", status.ExitStatus(), received, strings.Join(sent, "\x00"))
	}
}
