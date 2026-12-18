//go:build !linux

package processors

import "os/exec"

func setProcessGroup(cmd *exec.Cmd) {}

func killGroup(cmd *exec.Cmd) {
	if cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
}

// RunSandboxChild does nothing off Linux: processors run without rlimits.
func RunSandboxChild() {}

// procRSS is not available off Linux.
func procRSS(int) int64 { return 0 }
