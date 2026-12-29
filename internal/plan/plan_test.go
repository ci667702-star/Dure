package plan

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func inst(id string, rev int, ph core.Phase, age time.Duration) core.Instance {
	return core.Instance{ID: id, Revision: rev, Phase: ph, Started: t0.Add(-age), ReadyAt: t0.Add(-age)}
}

func input(replicas, target int, list ...core.Instance) Input {
	return Input{Now: t0, Replicas: replicas, Target: target, Policy: core.Rollout{MaxSurge: 1, BakeMs: 1000},
		Startup: 5 * time.Second, Instances: list}
}

const old = time.Minute

func TestDecide(t *testing.T) {
	R, S, U, X := core.Ready, core.Starting, core.Unready, core.Stopping
	bad := func(in Input, revs ...int) Input {
		in.Bad = map[int]bool{}
		for _, r := range revs {
			in.Bad[r] = true
		}
		return in
	}
	hold := input(2, 1)
	hold.HoldUntil = t0.Add(time.Second)
	for _, c := range []struct {
		name      string
		in        Input
		start     int
		drain     string
		converged bool
	}{
		{"빈 상태면 전부 띄운다", input(3, 1), 3, "[]", false},
		{"한 대가 죽으면 한 대만 띄운다", input(3, 1, inst("a", 1, R, old), inst("b", 1, R, old)), 1, "[]", false},
		{"다 있으면 가만히 있는다", input(2, 1, inst("a", 1, R, old), inst("b", 1, R, old)), 0, "[]", true},
		{"내려가는 중인 것은 세지 않는다", input(1, 1, inst("a", 1, X, old)), 1, "[]", false},
		{"배포는 여유 한 대부터 시작한다", input(2, 2, inst("a", 1, R, old), inst("b", 1, R, old)), 1, "[]", false},
		{"새 버전이 준비 중이면 예전 것을 내리지 않는다", input(2, 2, inst("a", 1, R, old), inst("b", 1, R, old), inst("c", 2, S, 0)), 0, "[]", false},
		{"준비됐어도 지켜보는 동안은 내리지 않는다", input(2, 2, inst("a", 1, R, old), inst("b", 1, R, old), inst("c", 2, R, 500*time.Millisecond)), 0, "[]", false},
		{"검증되면 하나 내리고 하나 더 띄운다", input(2, 2, inst("a", 1, R, old), inst("b", 1, R, old), inst("c", 2, R, 2*time.Second)), 1, "[a]", false},
		{"응답 없는 예전 것부터 내린다", input(2, 2, inst("a", 1, R, old), inst("b", 1, U, old)), 2, "[b]", false},
		{"불량 버전은 바로 내린다", bad(input(2, 1, inst("a", 1, R, old), inst("b", 1, R, old), inst("c", 2, R, old)), 2), 0, "[c]", true},
		{"불량이라도 유일하면 남긴다", bad(input(1, 1, inst("c", 2, R, old)), 2), 1, "[]", false},
		{"줄일 때는 준비 안 된 것부터", input(1, 1, inst("a", 1, R, old), inst("b", 1, S, 0)), 0, "[b]", true},
		{"줄일 때는 최근 것부터", input(1, 1, inst("a", 1, R, old), inst("b", 1, R, time.Second)), 0, "[b]", true},
		{"0대로 줄이면 전부 내린다", input(0, 1, inst("a", 1, R, old)), 0, "[a]", true},
		{"시작 제한을 넘기면 교체한다", input(1, 1, inst("a", 1, S, 6*time.Second)), 1, "[a]", false},
		{"연속 실패 중에는 기다린다", hold, 0, "[]", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			out := Decide(c.in)
			ids := []string{}
			for _, d := range out.Drain {
				ids = append(ids, d.ID)
			}
			if out.Start != c.start || fmt.Sprint(ids) != c.drain || out.Converged != c.converged {
				t.Errorf("start=%d drain=%v converged=%v, 기대값 %d %s %v", out.Start, ids, out.Converged, c.start, c.drain, c.converged)
			}
		})
	}
}

// 무작위로 고장을 내면서 두 규칙이 한 번도 깨지지 않는지, 고장이 멎으면 반드시 목표에 도달하는지 본다.
// 사람이 떠올리지 못한 순서까지 확인하기 위한 시험이다.
func TestDecideInvariants(t *testing.T) {
	for seed := range uint64(5000) {
		r := rand.New(rand.NewPCG(seed, 7))
		in := Input{Now: t0, Replicas: r.IntN(7), Target: 1, Bad: map[int]bool{}, Startup: 3 * time.Second,
			Policy: core.Rollout{MaxSurge: r.IntN(3), MaxUnavailable: r.IntN(3), BakeMs: 300}}
		if in.Policy.MaxSurge+in.Policy.MaxUnavailable == 0 {
			in.Policy.MaxSurge = 1
		}
		next, converged, newest := 0, false, 1
		for step := range 900 {
			in.Now = in.Now.Add(100 * time.Millisecond)
			calm := step > 300 // 이 뒤로는 고장도 변경도 없다
			if !calm {
				switch x := r.IntN(60); {
				case x == 0:
					newest++
					in.Target = newest
				case x == 1 && in.Target > 1:
					in.Bad[in.Target] = true // 불량 판정 뒤 되돌리기
					for in.Bad[in.Target] {
						in.Target--
					}
					if in.Target == 0 {
						newest++
						in.Target = newest
					}
				case x == 2:
					in.Replicas = r.IntN(7)
				}
			}
			var alive []core.Instance
			for _, i := range in.Instances {
				switch {
				case i.Phase == core.Stopping && r.IntN(3) == 0:
					continue
				case !calm && r.IntN(50) == 0:
					continue // 예고 없는 죽음
				case i.Phase == core.Starting && r.IntN(4) == 0:
					i.Phase, i.ReadyAt = core.Ready, in.Now
				case !calm && i.Phase == core.Ready && r.IntN(60) == 0:
					i.Phase = core.Unready
				case i.Phase == core.Unready && r.IntN(4) == 0:
					i.Phase, i.ReadyAt = core.Ready, in.Now
				}
				alive = append(alive, i)
			}
			in.Instances = alive

			trusted := func() (n int) {
				for _, i := range in.Instances {
					if i.Phase == core.Ready && !in.Bad[i.Revision] && (i.Revision != in.Target || in.Now.Sub(i.ReadyAt) >= 300*time.Millisecond) {
						n++
					}
				}
				return
			}
			running := func() (n int) {
				for _, i := range in.Instances {
					if i.Phase != core.Stopping && !in.Bad[i.Revision] {
						n++
					}
				}
				return
			}
			beforeT := trusted()
			out := Decide(in)
			for _, d := range out.Drain {
				for k := range in.Instances {
					if in.Instances[k].ID == d.ID {
						if in.Instances[k].Phase == core.Stopping {
							t.Fatalf("seed %d: 이미 내려가는 %s를 또 내림", seed, d.ID)
						}
						in.Instances[k].Phase = core.Stopping
					}
				}
			}
			for range out.Start {
				next++
				in.Instances = append(in.Instances, core.Instance{ID: fmt.Sprint(next), Revision: in.Target, Phase: core.Starting, Started: in.Now})
			}
			if limit := in.Replicas + in.Policy.MaxSurge; out.Start > 0 && running() > limit {
				t.Fatalf("seed %d step %d: %d대, 한계 %d대 초과", seed, step, running(), limit)
			}
			if floor := in.Replicas - in.Policy.MaxUnavailable; trusted() < min(beforeT, floor) {
				t.Fatalf("seed %d step %d: 믿을 수 있는 대수 %d → %d, 하한 %d", seed, step, beforeT, trusted(), floor)
			}
			converged = out.Converged
		}
		if !converged {
			t.Fatalf("seed %d: 고장이 멎었는데 목표에 도달하지 못함: %+v", seed, in)
		}
	}
}

func TestBackoff(t *testing.T) {
	for n, want := range map[int]time.Duration{0: 0, 1: 0, 2: 500 * time.Millisecond, 3: time.Second, 7: 16 * time.Second, 8: 30 * time.Second, 1000: 30 * time.Second} {
		if got := Backoff(n); got != want {
			t.Errorf("Backoff(%d) = %v, 기대값 %v", n, got, want)
		}
	}
}

func TestFailed(t *testing.T) {
	p := core.Rollout{MaxCrashes: 3, MaxErrorRate: 0.05, MinRequests: 20, DeadlineMs: 1000}
	for _, c := range []struct {
		v    Verdict
		want bool
	}{
		{Verdict{}, false},
		{Verdict{Crashes: 2}, false},
		{Verdict{Crashes: 3}, true},
		{Verdict{Requests: 19, Errors: 19}, false}, // 표본이 적으면 판단하지 않는다
		{Verdict{Requests: 20, Errors: 1}, false},  // 정확히 5%는 허용
		{Verdict{Requests: 20, Errors: 2}, true},
		{Verdict{SinceAdvance: 1001 * time.Millisecond}, true},
	} {
		if why, got := Failed(p, c.v); got != c.want {
			t.Errorf("%+v: %v (%s)", c.v, got, why)
		}
	}
}
