//go:build unix

package runtime

import (
	"os/exec"
	"syscall"
)

// 인스턴스를 별도 프로세스 그룹에 넣는다. 터미널의 Ctrl+C가 앱에 바로 전달돼
// 요청을 마칠 새도 없이 죽는 것을 막고, 앱이 띄운 자식까지 한 번에 정리하기 위해서다.
func isolate(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	dieWithParent(cmd.SysProcAttr)
}

func terminate(cmd *exec.Cmd) { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
func kill(cmd *exec.Cmd)      { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
func pause(cmd *exec.Cmd)     { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGSTOP) }
