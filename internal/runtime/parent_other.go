//go:build unix && !linux

package runtime

import "syscall"

// macOS 등에는 같은 기능이 없다. 두레가 강제 종료되면 앱이 남을 수 있다.
func dieWithParent(*syscall.SysProcAttr) {}
