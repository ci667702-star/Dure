// Package runtime은 인스턴스를 실제로 띄우고 끄는 일을 맡는다.
//
// 엔진은 Runtime 인터페이스만 안다. 지금은 일반 프로세스를 띄우지만,
// 같은 인터페이스로 컨테이너 실행기를 붙일 수 있다.
package runtime

import "github.com/ci667702-star/Dure/internal/core"

// Runtime은 Spec대로 인스턴스를 하나 띄운다.
type Runtime interface {
	Start(spec core.Spec, id string) (Handle, error)
}

// Handle은 떠 있는 인스턴스 하나를 다룬다. 모든 메서드는 이미 끝난 뒤에 불러도 안전하다.
type Handle interface {
	Addr() string // "127.0.0.1:포트"
	PID() int
	Terminate()            // 정중한 종료 요청
	Kill()                 // 즉시 강제 종료
	Pause()                // 멈춤(장애 주입용). 프로세스는 살아 있지만 응답하지 않는다
	Done() <-chan struct{} // 끝나면 닫힌다
	Err() error            // Done 이후의 종료 이유
	Logs() []string        // 최근 출력
}
