// Package plan은 "원하는 상태"와 "실제 상태"의 차이를 보고 다음에 할 일을 정한다.
//
// 이 패키지는 순수 함수만 가진다. 시계도, 프로세스도, 네트워크도 모른다.
// 그래서 배포 순서 같은 까다로운 규칙을 서버를 띄우지 않고 전부 시험할 수 있다.
package plan

import (
	"fmt"
	"sort"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
)

// Input은 한 서비스에 대해 판단에 필요한 모든 것이다.
type Input struct {
	Now       time.Time
	Replicas  int
	Target    int
	Bad       map[int]bool // 실패 판정된 리비전. 가용 대수로 치지 않는다
	Policy    core.Rollout
	Startup   time.Duration
	Instances []core.Instance
	HoldUntil time.Time // 연속 실패 뒤 다시 띄우기까지 기다릴 시각
}

// Drain은 내릴 인스턴스와 그 이유다.
type Drain struct {
	ID     string
	Reason string
}

// Output은 이번에 할 일이다.
type Output struct {
	Start     int // 목표 리비전으로 새로 띄울 수
	Drain     []Drain
	Converged bool // 목표 리비전만 남았고 전부 검증됨
	Available int  // 지금 믿고 쓸 수 있는 인스턴스 수
}

// Decide는 다음 행동을 정한다. 지키는 규칙은 두 가지다.
//
//  1. 새로 띄울 때 전체 대수는 Replicas+MaxSurge를 넘지 않는다.
//     내려가는 중인 것과, 마지막 수단으로 남겨 둔 불량 버전은 세지 않는다.
//  2. 배포 중 믿을 수 있는 대수를 Replicas-MaxUnavailable 밑으로 스스로 떨어뜨리지 않는다.
func Decide(in Input) Output {
	var out Output
	var cur, old []core.Instance
	drained := map[string]bool{}
	drain := func(i core.Instance, reason string) {
		out.Drain = append(out.Drain, Drain{i.ID, reason})
		drained[i.ID] = true
	}

	for _, i := range in.Instances {
		if i.Phase == core.Stopping {
			continue
		}
		if i.Phase == core.Starting && in.Now.Sub(i.Started) > in.Startup {
			drain(i, "시작 제한 시간 안에 준비되지 않음")
			continue
		}
		if i.Revision == in.Target {
			cur = append(cur, i)
		} else {
			old = append(old, i)
		}
	}

	// 믿을 수 있는 인스턴스: 목표 리비전은 bake 시간을 넘긴 것, 예전 리비전은 ready인 것.
	trusted := func(i core.Instance) bool {
		if i.Phase != core.Ready || in.Bad[i.Revision] {
			return false
		}
		return i.Revision != in.Target || in.Now.Sub(i.ReadyAt) >= core.Ms(in.Policy.BakeMs)
	}
	curReady := 0
	for _, i := range cur {
		if trusted(i) {
			out.Available++
		}
		if i.Phase == core.Ready {
			curReady++
		}
	}
	for _, i := range old {
		if trusted(i) {
			out.Available++
		}
	}

	// 1) 목표보다 많으면 줄이기. 준비 안 된 것, 그다음 가장 최근에 뜬 것부터.
	// 반드시 예전 리비전 정리보다 먼저 한다. 순서가 바뀌면 곧 내릴 인스턴스를 믿고 예전 것까지
	// 내려서 규칙 2가 깨진다(대수 줄이기와 배포가 겹칠 때. TestDecideInvariants가 찾아냈다).
	if extra := len(cur) - in.Replicas; extra > 0 {
		rank := func(i core.Instance) int {
			switch {
			case trusted(i):
				return 2
			case i.Phase == core.Ready:
				return 1
			}
			return 0
		}
		sort.SliceStable(cur, func(a, b int) bool {
			if ra, rb := rank(cur[a]), rank(cur[b]); ra != rb {
				return ra < rb
			}
			return cur[a].Started.After(cur[b].Started)
		})
		for _, i := range cur[:extra] {
			if trusted(i) {
				out.Available--
			}
			drain(i, "대수 줄이기")
		}
		cur = cur[extra:]
	}

	// 2) 예전 리비전 줄이기. 쓸모없는 것부터 내린다.
	sort.SliceStable(old, func(a, b int) bool { return !trusted(old[a]) && trusted(old[b]) })
	floor := max(in.Replicas-in.Policy.MaxUnavailable, 0)
	healthyLeft := out.Available > 0 || curReady > 0
	for _, i := range old {
		switch {
		case in.Bad[i.Revision] && i.Phase == core.Ready && !healthyLeft && in.Replicas > 0:
			// 불량 버전이라도 이것뿐이면 남긴다. 일부 실패가 전부 실패보다 낫다.
		case !trusted(i):
			drain(i, "예전 버전 정리")
		case out.Available > floor:
			drain(i, "새 버전으로 교체")
			out.Available--
		}
	}

	// 3) 모자라면 띄우기. 내려가는 중인 것도 자리를 차지하지 않는다(요청을 더 받지 않으므로).
	// 불량 버전도 자리로 치지 않는다. 치면 "불량만 남았는데 자리가 없어 정상을 못 띄우는" 교착이 생긴다.
	oldLeft, badLeft := 0, 0
	for _, i := range old {
		switch {
		case drained[i.ID]:
		case in.Bad[i.Revision]:
			badLeft++
		default:
			oldLeft++
		}
	}
	want := in.Replicas - len(cur)
	room := in.Replicas + in.Policy.MaxSurge - len(cur) - oldLeft
	if oldLeft == 0 {
		room = want
	}
	if n := min(want, room); n > 0 && !in.Now.Before(in.HoldUntil) {
		out.Start = n
	}

	if oldLeft+badLeft == 0 && len(cur) == in.Replicas {
		out.Converged = true
		for _, i := range cur {
			out.Converged = out.Converged && trusted(i)
		}
	}
	return out
}

// Backoff는 연속 실패 횟수에 따라 다시 띄우기 전 기다릴 시간이다.
// 첫 실패는 바로 다시 띄우고, 그 뒤로 두 배씩 늘려 30초에서 멈춘다.
func Backoff(failures int) time.Duration {
	if failures <= 1 {
		return 0
	}
	d := 500 * time.Millisecond << min(failures-2, 10)
	return min(d, 30*time.Second)
}

// Verdict는 새 버전을 계속 배포해도 되는지에 대한 판정 재료다.
type Verdict struct {
	Crashes      int
	Requests     int
	Errors       int
	SinceAdvance time.Duration // 마지막으로 ready 수가 늘어난 뒤 지난 시간
}

// Failed는 배포를 되돌려야 하면 그 이유를 돌려준다.
func Failed(p core.Rollout, v Verdict) (string, bool) {
	if v.Crashes >= p.MaxCrashes {
		return fmt.Sprintf("새 버전이 %d번 죽음", v.Crashes), true
	}
	if v.Requests >= p.MinRequests && float64(v.Errors)/float64(v.Requests) > p.MaxErrorRate {
		return fmt.Sprintf("새 버전 오류율 %.0f%% (%d/%d)", 100*float64(v.Errors)/float64(v.Requests), v.Errors, v.Requests), true
	}
	if v.SinceAdvance > core.Ms(p.DeadlineMs) {
		return fmt.Sprintf("%.0f초 동안 배포가 진행되지 않음", v.SinceAdvance.Seconds()), true
	}
	return "", false
}
