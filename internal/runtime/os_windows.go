package runtime

import "os/exec"

// Windows에는 SIGTERM·SIGSTOP이 없다. 요청 비우기는 엔진이 먼저 끝내므로 바로 종료해도
// 처리 중인 요청을 잃지 않지만, 앱의 자체 마무리 작업은 실행되지 않는다.
func isolate(*exec.Cmd)       {}
func terminate(cmd *exec.Cmd) { _ = cmd.Process.Kill() }
func kill(cmd *exec.Cmd)      { _ = cmd.Process.Kill() }
func pause(*exec.Cmd)         {}
