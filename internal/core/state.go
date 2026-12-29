package core

import "time"

// Phase는 인스턴스의 생애 단계다.
type Phase string

const (
	Starting Phase = "starting" // 프로세스는 떴지만 아직 헬스체크를 통과하지 못함
	Ready    Phase = "ready"    // 요청을 받는 중
	Unready  Phase = "unready"  // 떠 있지만 응답이 없어 요청에서 제외됨
	Stopping Phase = "stopping" // 남은 요청을 마치고 내려가는 중
)

// Instance는 실제로 떠 있는 프로세스 하나다.
type Instance struct {
	ID       string    `json:"id"`
	Service  string    `json:"service"`
	Revision int       `json:"revision"`
	Version  string    `json:"version"`
	Addr     string    `json:"addr"`
	PID      int       `json:"pid"`
	Phase    Phase     `json:"phase"`
	Started  time.Time `json:"started"`
	ReadyAt  time.Time `json:"readyAt"` // 마지막으로 ready가 된 시각
}

// Revision은 한 번 배포된 Spec의 고정된 사본이다. 되돌리기는 예전 Revision을 다시 가리키는 것이다.
type Revision struct {
	Number int  `json:"number"`
	Spec   Spec `json:"spec"`
}

// RolloutPhase는 배포 상태다.
type RolloutPhase string

const (
	Steady      RolloutPhase = "steady"
	Progressing RolloutPhase = "progressing"
	RollingBack RolloutPhase = "rollingback"
)

// Service는 저장되는 상태다. 프로세스 목록은 저장하지 않는다(재시작하면 새로 만든다).
type Service struct {
	Name     string           `json:"name"`
	Replicas int              `json:"replicas"`
	Target   int              `json:"target"` // 지금 맞추려는 리비전
	Stable   int              `json:"stable"` // 마지막으로 검증된 리비전 (0이면 아직 없음)
	NextRev  int              `json:"nextRev"`
	Revs     map[int]Revision `json:"revs"`
	Phase    RolloutPhase     `json:"phase"`
	Reason   string           `json:"reason,omitempty"` // 마지막 롤백 이유
	Bad      map[int]bool     `json:"bad,omitempty"`    // 실패로 판정된 리비전
}

// Event는 화면과 로그에 남기는 사건이다.
type Event struct {
	Seq     int64     `json:"seq"`
	At      time.Time `json:"at"`
	Service string    `json:"service"`
	Kind    string    `json:"kind"`
	Msg     string    `json:"msg"`
	Inst    string    `json:"inst,omitempty"`
}
