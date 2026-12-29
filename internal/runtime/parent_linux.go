package runtime

import "syscall"

// 두레가 kill -9로 죽어도 앱이 주인 없이 남지 않게 한다.
func dieWithParent(a *syscall.SysProcAttr) { a.Pdeathsig = syscall.SIGKILL }
