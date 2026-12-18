//go:build linux

package processors

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

// setProcessGroup puts the child in its own process group (so the whole tree
// can be killed) and asks the kernel to kill it if the server dies.
func setProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}

func killGroup(cmd *exec.Cmd) {
	if cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}

// RunSandboxChild must be called first thing in main (and in TestMain of tests
// that run processors with limits). When the process was started as the sandbox
// helper (`<exe> __sandbox --as=N ... -- cmd args`) it applies the resource
// limits to itself and replaces itself with the command, so the limits bind the
// command and its children; it never returns. Otherwise it returns at once.
//
// Go cannot set the rlimits of a child between fork and exec, hence the helper.
func RunSandboxChild() {
	if len(os.Args) < 2 || os.Args[1] != "__sandbox" {
		return
	}
	args := os.Args[2:]
	var limits = map[string]int{"as": syscall.RLIMIT_AS, "cpu": syscall.RLIMIT_CPU, "fsize": syscall.RLIMIT_FSIZE, "nofile": syscall.RLIMIT_NOFILE}
	i := 0
	for ; i < len(args) && args[i] != "--"; i++ {
		name, val, ok := strings.Cut(strings.TrimPrefix(args[i], "--"), "=")
		res, known := limits[name]
		n, err := strconv.ParseUint(val, 10, 64)
		if !ok || !known || err != nil {
			fmt.Fprintf(os.Stderr, "sandbox: bad option %q\n", args[i])
			os.Exit(125)
		}
		if err := syscall.Setrlimit(res, &syscall.Rlimit{Cur: n, Max: n}); err != nil {
			fmt.Fprintf(os.Stderr, "sandbox: setting %s: %v\n", name, err)
			os.Exit(125)
		}
	}
	// No core dumps, whatever the limits above say.
	_ = syscall.Setrlimit(syscall.RLIMIT_CORE, &syscall.Rlimit{})
	if i+1 >= len(args) {
		fmt.Fprintln(os.Stderr, "sandbox: no command")
		os.Exit(125)
	}
	argv := args[i+1:]
	path, err := exec.LookPath(argv[0])
	if err != nil {
		fmt.Fprintf(os.Stderr, "sandbox: %v\n", err)
		os.Exit(127)
	}
	err = syscall.Exec(path, argv, os.Environ())
	fmt.Fprintf(os.Stderr, "sandbox: exec %s: %v\n", path, err)
	os.Exit(126)
}

// procRSS is the resident memory of a process, 0 when it cannot be read.
func procRSS(pid int) int64 {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/statm")
	if err != nil {
		return 0
	}
	f := strings.Fields(string(b))
	if len(f) < 2 {
		return 0
	}
	pages, err := strconv.ParseInt(f[1], 10, 64)
	if err != nil {
		return 0
	}
	return pages * int64(os.Getpagesize())
}
