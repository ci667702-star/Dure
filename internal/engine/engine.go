// Package engine은 두레의 심장이다. "원하는 상태"와 "실제 상태"를 끊임없이 비교해 차이를 없앤다.
//
// 동시성 원칙: 상태를 바꾸는 코드는 전부 고루틴 하나(loop)에서만 돈다. 프로세스 종료, 헬스체크 결과,
// 사용자 명령은 모두 함수로 포장해 채널로 보낸다. 그래서 상태에는 잠금이 필요 없고,
// "종료 처리와 배포가 동시에 상태를 건드리는" 종류의 버그가 구조적으로 생기지 않는다.
package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
	"github.com/ci667702-star/Dure/internal/health"
	"github.com/ci667702-star/Dure/internal/plan"
	"github.com/ci667702-star/Dure/internal/proxy"
	"github.com/ci667702-star/Dure/internal/runtime"
)

const (
	tick        = 50 * time.Millisecond
	provenAfter = 10 * time.Second // ready로 이만큼 버티면 "제대로 뜬 것"으로 본다
	keepRevs    = 10
	keepEvents  = 300
)

var (
	ErrNotFound = errors.New("없는 대상입니다")
	ErrClosed   = errors.New("두레가 종료 중입니다")
)

type instance struct {
	core.Instance
	h        runtime.Handle
	cancel   context.CancelFunc // 헬스체크 중단
	fails    int                // 연속 헬스체크 실패
	failedAt time.Time          // 연속 실패가 시작된 시각
	proven   bool
	stopAt   time.Time // 내리기 시작한 시각
	termAt   time.Time // 종료 신호를 보낸 시각
	killed   bool
	stopWhy  string
	wasReady bool
}

type service struct {
	core.Service
	inst     map[string]*instance
	pool     *proxy.Pool
	deleting bool

	failures  map[int]int       // 리비전별 연속 조기 종료 횟수
	lastFail  map[int]time.Time // 리비전별 마지막 조기 종료 시각
	holdUntil time.Time

	// 배포 한 번 동안의 기록
	began     time.Time
	advanced  time.Time
	best      int
	crashes   int
	failedAt0 int64
	base      proxy.RevCount
	warned    bool

	// 복구 시간 측정
	hurtAt       time.Time
	lastRecovery time.Duration
	restarts     int
	rollbacks    int
}

// Engine은 서비스들을 관리한다.
type Engine struct {
	rt      runtime.Runtime
	Proxy   *proxy.Proxy
	store   Store
	cmds    chan func()
	quit    chan struct{} // Close가 끝나면 닫힌다
	svcs    map[string]*service
	events  []core.Event
	eventNo int64
	instNo  int
	closing bool
	now     func() time.Time
}

// New는 저장된 상태를 읽어 엔진을 시작한다.
func New(rt runtime.Runtime, store Store) (*Engine, error) {
	saved, err := store.Load()
	if err != nil {
		return nil, err
	}
	e := &Engine{
		rt: rt, store: store, Proxy: proxy.New(),
		cmds: make(chan func(), 256), quit: make(chan struct{}),
		svcs: map[string]*service{}, now: time.Now,
	}
	for _, s := range saved {
		e.adopt(s)
		e.event(s.Name, "restore", "", "저장된 상태에서 복원 (%s, %d대)", e.svcs[s.Name].version(s.Target), s.Replicas)
	}
	go e.loop()
	return e, nil
}

func (e *Engine) adopt(s core.Service) *service {
	if s.Bad == nil {
		s.Bad = map[int]bool{}
	}
	sv := &service{Service: s, inst: map[string]*instance{}, pool: e.Proxy.Pool(s.Name), failures: map[int]int{}, lastFail: map[int]time.Time{}}
	e.svcs[s.Name] = sv
	e.beginRollout(sv)
	return sv
}

func (s *service) version(rev int) string { return s.Revs[rev].Spec.Version }

func (e *Engine) loop() {
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case f := <-e.cmds:
			f()
			// 쌓인 것을 한꺼번에 처리한 뒤 한 번만 판단한다.
			for len(e.cmds) > 0 {
				(<-e.cmds)()
			}
		case <-t.C:
		}
		for _, name := range slices.Sorted(maps.Keys(e.svcs)) {
			e.reconcile(e.svcs[name])
		}
		if e.closing && len(e.svcs) == 0 {
			close(e.quit)
			return
		}
	}
}

// post는 비동기 사건을 loop에 넘긴다. 엔진이 끝났으면 버린다.
func (e *Engine) post(f func()) {
	select {
	case e.cmds <- f:
	case <-e.quit:
	}
}

// do는 loop 안에서 f를 실행하고 결과를 기다린다.
func (e *Engine) do(f func() error) error {
	res := make(chan error, 1)
	e.post(func() { res <- f() })
	select {
	case err := <-res:
		return err
	case <-e.quit:
		select { // 끝나기 직전에 처리됐을 수 있다
		case err := <-res:
			return err
		default:
			return ErrClosed
		}
	}
}

func (e *Engine) event(svc, kind, inst, format string, a ...any) {
	e.eventNo++
	e.events = append(e.events, core.Event{Seq: e.eventNo, At: e.now(), Service: svc, Kind: kind, Inst: inst, Msg: fmt.Sprintf(format, a...)})
	if len(e.events) > keepEvents {
		e.events = slices.Clone(e.events[len(e.events)-keepEvents:])
	}
}

func (e *Engine) save() error {
	var list []core.Service
	for _, name := range slices.Sorted(maps.Keys(e.svcs)) {
		if s := e.svcs[name]; !s.deleting {
			list = append(list, s.Service)
		}
	}
	return e.store.Save(list)
}

// saveOrWarn은 이미 벌어진 변화(배포 완료 등)를 저장한다. 실패해도 서비스는 계속 돌아야 하므로 알리기만 한다.
func (e *Engine) saveOrWarn(s *service) {
	if err := e.save(); err != nil {
		e.event(s.Name, "warn", "", "상태 저장 실패: %v", err)
	}
}

// ---- 사용자 명령 ----

// Apply는 서비스를 만들거나 바꾼다. 대수만 다르면 배포 없이 대수만 바꾼다.
func (e *Engine) Apply(spec core.Spec) error {
	if err := spec.Normalize(); err != nil {
		return err
	}
	return e.do(func() error {
		if e.closing {
			return ErrClosed
		}
		s := e.svcs[spec.Name]
		if s != nil && s.deleting {
			return fmt.Errorf("%s: 삭제가 끝난 뒤 다시 시도하세요", spec.Name)
		}
		if s == nil {
			s = e.adopt(core.Service{
				Name: spec.Name, Replicas: spec.Replicas, Target: 1, NextRev: 2, Phase: core.Progressing,
				Revs: map[int]core.Revision{1: {Number: 1, Spec: spec}},
			})
			e.event(s.Name, "deploy", "", "%s 시작 (%d대)", spec.Version, spec.Replicas)
			return e.save()
		}
		e.scale(s, spec.Replicas)
		if !sameTemplate(s.Revs[s.Target].Spec, spec) {
			e.deploy(s, spec)
		}
		return e.save()
	})
}

func sameTemplate(a, b core.Spec) bool {
	a.Replicas, b.Replicas = 0, 0
	if len(a.Env) == 0 && len(b.Env) == 0 {
		a.Env, b.Env = nil, nil
	}
	return reflect.DeepEqual(a, b)
}

func (e *Engine) deploy(s *service, spec core.Spec) {
	from := s.version(s.Target)
	n := s.NextRev
	s.NextRev++
	s.Revs[n] = core.Revision{Number: n, Spec: spec}
	s.Target, s.Phase, s.Reason = n, core.Progressing, ""
	e.beginRollout(s)
	e.event(s.Name, "deploy", "", "%s → %s 배포 시작", from, spec.Version)
}

func (e *Engine) beginRollout(s *service) {
	now := e.now()
	s.began, s.advanced, s.holdUntil = now, now, time.Time{}
	s.best, s.crashes, s.warned = 0, 0, false
	_, s.failedAt0 = s.pool.Stats.Totals()
	s.base = s.pool.Rev(s.Target)
}

func (e *Engine) scale(s *service, n int) {
	if n == s.Replicas {
		return
	}
	e.event(s.Name, "scale", "", "%d대 → %d대", s.Replicas, n)
	s.Replicas = n
	s.hurtAt = time.Time{}
	s.advanced = e.now()
}

// Scale은 대수를 바꾼다.
func (e *Engine) Scale(name string, n int) error {
	if n < 0 || n > 50 {
		return fmt.Errorf("대수는 0~50이어야 합니다: %d", n)
	}
	return e.with(name, func(s *service) error { e.scale(s, n); return e.save() })
}

// Deploy는 버전과 환경 변수만 바꿔 배포한다.
func (e *Engine) Deploy(name, version string, env map[string]string) error {
	if version == "" {
		return errors.New("version이 비어 있습니다")
	}
	return e.with(name, func(s *service) error {
		spec := s.Revs[s.Target].Spec
		spec.Version, spec.Env, spec.Replicas = version, maps.Clone(env), s.Replicas
		if sameTemplate(s.Revs[s.Target].Spec, spec) {
			return fmt.Errorf("이미 %s입니다", version)
		}
		e.deploy(s, spec)
		return e.save()
	})
}

// Rollback은 사람이 직접 진행 중인 배포를 되돌린다.
func (e *Engine) Rollback(name string) error {
	return e.with(name, func(s *service) error {
		if s.Phase != core.Progressing || s.Stable == 0 {
			return errors.New("되돌릴 배포가 없습니다")
		}
		e.rollback(s, "사용자 요청")
		return nil
	})
}

// Delete는 서비스를 정상 종료 절차로 내린다.
func (e *Engine) Delete(name string) error {
	return e.with(name, func(s *service) error {
		s.deleting = true
		e.event(name, "delete", "", "서비스 삭제 시작")
		return e.save()
	})
}

func (e *Engine) with(name string, f func(*service) error) error {
	return e.do(func() error {
		s := e.svcs[name]
		if s == nil || s.deleting {
			return ErrNotFound
		}
		return f(s)
	})
}

// Kill은 장애 주입용으로 인스턴스를 예고 없이 죽인다(kill -9).
func (e *Engine) Kill(id string) error {
	return e.fault(id, "강제 종료 주입 (kill -9)", runtime.Handle.Kill)
}

// Pause는 장애 주입용으로 인스턴스를 멈춘다. 프로세스는 살아 있지만 응답하지 않는다.
func (e *Engine) Pause(id string) error {
	return e.fault(id, "멈춤 주입 (SIGSTOP)", runtime.Handle.Pause)
}

func (e *Engine) fault(id, msg string, f func(runtime.Handle)) error {
	return e.do(func() error {
		for _, s := range e.svcs {
			if i := s.inst[id]; i != nil {
				e.event(s.Name, "fault", id, "%s", msg)
				f(i.h)
				return nil
			}
		}
		return ErrNotFound
	})
}

// Logs는 인스턴스의 최근 출력이다.
func (e *Engine) Logs(id string) (lines []string, err error) {
	err = e.do(func() error {
		for _, s := range e.svcs {
			if i := s.inst[id]; i != nil {
				lines = i.h.Logs()
				return nil
			}
		}
		return ErrNotFound
	})
	return
}

// Close는 모든 인스턴스를 정상 종료 절차로 내린다. 저장된 상태는 그대로 두어 다음 시작 때 복원한다.
func (e *Engine) Close() {
	e.post(func() { e.closing = true })
	<-e.quit
}

// ---- 조정 ----

func (e *Engine) reconcile(s *service) {
	now := e.now()
	if e.closing || s.deleting {
		for _, i := range s.inst {
			e.stop(s, i, "서비스 종료")
		}
		e.advanceStops(s, now)
		if len(s.inst) == 0 {
			delete(e.svcs, s.Name)
			e.Proxy.Remove(s.Name)
			if s.deleting {
				e.event(s.Name, "delete", "", "서비스 삭제 완료")
			}
		}
		return
	}

	for _, i := range s.inst {
		if !i.proven && i.Phase == core.Ready && now.Sub(i.ReadyAt) >= provenAfter {
			i.proven = true
			s.failures[i.Revision] = 0
		}
	}

	spec := s.Revs[s.Target].Spec
	list := make([]core.Instance, 0, len(s.inst))
	for _, id := range slices.Sorted(maps.Keys(s.inst)) {
		list = append(list, s.inst[id].Instance)
	}
	out := plan.Decide(plan.Input{
		Now: now, Replicas: s.Replicas, Target: s.Target, Bad: s.Bad, Policy: spec.Rollout,
		Startup: core.Ms(spec.Health.StartupMs), Instances: list, HoldUntil: s.holdUntil,
	})

	if s.Phase == core.Progressing && e.judge(s, spec, now) {
		return // 목표가 바뀌었으니 다음 차례에 새로 판단한다
	}
	for _, d := range out.Drain {
		i := s.inst[d.ID]
		if i.Phase == core.Starting && now.Sub(i.Started) > core.Ms(spec.Health.StartupMs) {
			e.crashed(s, i.Revision, i.Started) // 준비에 실패한 것도 죽은 것과 같이 센다
		}
		e.stop(s, i, d.Reason)
	}
	for range out.Start {
		e.start(s, now)
	}
	e.advanceStops(s, now)
	if out.Converged {
		e.converged(s, now)
	}
	e.measure(s, now)
}

// judge는 진행 중인 배포를 채점한다. 되돌렸으면 true.
func (e *Engine) judge(s *service, spec core.Spec, now time.Time) bool {
	ready := 0
	for _, i := range s.inst {
		if i.Revision == s.Target && i.Phase == core.Ready {
			ready++
		}
	}
	if ready > s.best {
		s.best, s.advanced = ready, now
	}
	if ready >= s.Replicas {
		s.advanced = now // 다 떴고 지켜보는 중이거나 예전 버전이 내려가는 중
	}
	c := s.pool.Rev(s.Target)
	why, failed := plan.Failed(spec.Rollout, plan.Verdict{
		Crashes: s.crashes, Requests: c.Requests - s.base.Requests, Errors: c.Errors - s.base.Errors,
		SinceAdvance: now.Sub(s.advanced),
	})
	if !failed {
		return false
	}
	if s.Stable != 0 && s.Stable != s.Target {
		e.rollback(s, why)
		return true
	}
	if !s.warned { // 첫 배포는 돌아갈 곳이 없다. 알리고 계속 시도한다
		s.warned = true
		e.event(s.Name, "warn", "", "%s, 되돌릴 이전 버전이 없어 계속 시도함", why)
	}
	return false
}

func (e *Engine) rollback(s *service, why string) {
	bad := s.Target
	s.Bad[bad] = true
	s.Target, s.Phase, s.Reason = s.Stable, core.RollingBack, why
	s.rollbacks++
	failed0 := s.failedAt0
	began := s.began
	e.beginRollout(s)
	s.failedAt0, s.began = failed0, began // 배포 시작부터의 총 피해를 보고하려고 유지
	e.event(s.Name, "rollback", "", "%s → %s 자동 되돌리기: %s", s.version(bad), s.version(s.Target), why)
	e.sync(s)
	e.saveOrWarn(s)
}

func (e *Engine) converged(s *service, now time.Time) {
	if s.Phase == core.Steady {
		return
	}
	_, failed := s.pool.Stats.Totals()
	what := "배포 완료"
	if s.Phase == core.RollingBack {
		what = "되돌리기 완료"
	}
	e.event(s.Name, "done", "", "%s %s (%.1f초, 실패한 요청 %d건)", s.version(s.Target), what, now.Sub(s.began).Seconds(), failed-s.failedAt0)
	s.Phase, s.Stable = core.Steady, s.Target
	inUse := map[int]bool{s.Stable: true} // 아직 내려가는 중인 인스턴스의 종료 설정은 남겨 둔다
	for _, i := range s.inst {
		inUse[i.Revision] = true
	}
	revs := slices.Sorted(maps.Keys(s.Revs))
	for _, n := range revs[:max(0, len(revs)-keepRevs)] {
		if !inUse[n] {
			delete(s.Revs, n)
			delete(s.Bad, n)
			delete(s.failures, n)
			delete(s.lastFail, n)
		}
	}
	e.saveOrWarn(s)
}

// measure는 장애로 대수가 모자란 순간부터 다시 채워질 때까지의 시간을 잰다.
func (e *Engine) measure(s *service, now time.Time) {
	if s.hurtAt.IsZero() || s.Phase != core.Steady {
		if s.Phase != core.Steady {
			s.hurtAt = time.Time{}
		}
		return
	}
	ready := 0
	for _, i := range s.inst {
		if i.Phase == core.Ready {
			ready++
		}
	}
	if ready >= s.Replicas {
		s.lastRecovery = now.Sub(s.hurtAt)
		s.hurtAt = time.Time{}
		e.event(s.Name, "recovered", "", "%d대 모두 정상, %.2f초 만에 복구", ready, s.lastRecovery.Seconds())
	}
}

func (e *Engine) start(s *service, now time.Time) {
	rev := s.Revs[s.Target]
	e.instNo++
	id := fmt.Sprintf("%s-%d-%s", s.Name, rev.Number, suffix(e.instNo))
	h, err := e.rt.Start(rev.Spec, id)
	if err != nil {
		e.event(s.Name, "crash", id, "%v", err)
		e.crashed(s, rev.Number, now)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	i := &instance{h: h, cancel: cancel, Instance: core.Instance{
		ID: id, Service: s.Name, Revision: rev.Number, Version: rev.Spec.Version,
		Addr: h.Addr(), PID: h.PID(), Phase: core.Starting, Started: now,
	}}
	s.inst[id] = i
	e.event(s.Name, "start", id, "%s 시작", rev.Spec.Version)
	go func() { <-h.Done(); e.post(func() { e.exited(s, i) }) }()
	go health.Watch(ctx, h.Addr(), rev.Spec.Health, func(ok bool) { e.post(func() { e.probed(s, i, ok) }) })
}

// suffix는 번호를 헷갈리지 않는 짧은 글자로 바꾼다. 화면에서 인스턴스를 구분하기 쉽게 한다.
func suffix(n int) string {
	const abc = "abcdefghjkmnpqrstuvwxyz23456789" // l, i, o, 0, 1 제외
	b := make([]byte, 4)
	x := uint32(n) * 2654435761
	for k := range b {
		b[k] = abc[x%uint32(len(abc))]
		x /= uint32(len(abc))
	}
	return string(b)
}

func (e *Engine) probed(s *service, i *instance, ok bool) {
	if s.inst[i.ID] != i || i.Phase == core.Stopping {
		return
	}
	h := s.Revs[i.Revision].Spec.Health
	if ok {
		i.fails = 0
		s.pool.Healthy(i.ID)
		if i.Phase != core.Ready {
			i.Phase, i.ReadyAt = core.Ready, e.now()
			if !i.wasReady {
				i.wasReady = true
				e.event(s.Name, "ready", i.ID, "%s 준비 완료 (%.2f초)", i.Version, i.ReadyAt.Sub(i.Started).Seconds())
			} else {
				e.event(s.Name, "ready", i.ID, "응답 회복")
			}
			e.sync(s)
		}
		return
	}
	if i.fails++; i.fails == 1 {
		i.failedAt = e.now()
	}
	switch {
	case i.Phase == core.Ready && i.fails >= h.FailureThreshold:
		i.Phase = core.Unready
		e.hurt(s, i.failedAt) // 알아차린 때가 아니라 실패가 시작된 때부터 센다
		e.event(s.Name, "unready", i.ID, "헬스체크 %d번 연속 실패, 요청에서 제외", i.fails)
		e.sync(s)
	case i.Phase == core.Unready && i.fails >= 2*h.FailureThreshold && !i.killed:
		i.killed = true
		e.event(s.Name, "killed", i.ID, "계속 응답이 없어 강제 종료")
		i.h.Kill()
	}
}

func (e *Engine) hurt(s *service, since time.Time) {
	if s.hurtAt.IsZero() && s.Phase == core.Steady {
		s.hurtAt = since
	}
}

func (e *Engine) exited(s *service, i *instance) {
	i.cancel()
	delete(s.inst, i.ID)
	s.pool.Forget(i.ID)
	if i.Phase == core.Stopping {
		e.event(s.Name, "stopped", i.ID, "%s 종료 (%s)", i.Version, i.stopWhy)
		return
	}
	e.sync(s)
	e.hurt(s, e.now())
	why := "정상 코드로 끝남"
	if err := i.h.Err(); err != nil {
		why = err.Error()
	}
	e.event(s.Name, "crash", i.ID, "%s 죽음 (%s)", i.Version, why)
	s.restarts++
	if i.proven {
		// 잘 돌다가 죽은 것은 바로 다시 띄운다.
		if i.Revision == s.Target {
			s.crashes++
		}
		return
	}
	e.crashed(s, i.Revision, i.Started)
}

// crashed는 뜨자마자 죽은 횟수를 세고, 되풀이되면 다시 띄우기를 점점 늦춘다.
//
// "다시 띄웠는데 또 죽었다"만 연속 실패다. 지난 실패보다 먼저 떠 있던 인스턴스가 죽은 것은
// 같은 사고로 함께 죽은 것이므로 횟수를 올리지 않는다. 이 구분이 없으면 세 대가 동시에
// 죽었을 때 세 번 실패한 것으로 세어, 가장 급한 순간에 복구를 미루게 된다.
func (e *Engine) crashed(s *service, rev int, started time.Time) {
	if s.failures[rev] == 0 || !started.Before(s.lastFail[rev]) {
		s.failures[rev]++
	}
	s.lastFail[rev] = e.now()
	if rev != s.Target {
		return
	}
	s.crashes++
	if d := plan.Backoff(s.failures[rev]); d > 0 {
		s.holdUntil = e.now().Add(d)
	}
}

// stop은 새 요청을 끊고 내리기를 시작한다. 실제 종료는 advanceStops가 단계별로 진행한다.
func (e *Engine) stop(s *service, i *instance, why string) {
	if i.Phase == core.Stopping {
		return
	}
	i.Phase, i.stopAt, i.stopWhy = core.Stopping, e.now(), why
	i.cancel()
	e.sync(s)
	e.event(s.Name, "drain", i.ID, "%s 새 요청 차단, 남은 요청 처리 중 (%s)", i.Version, why)
}

// advanceStops는 "요청 차단 → 남은 요청 완료 → 종료 신호 → (안 끝나면) 강제 종료"를 진행한다.
func (e *Engine) advanceStops(s *service, now time.Time) {
	for _, i := range s.inst {
		if i.Phase != core.Stopping {
			continue
		}
		st := s.Revs[i.Revision].Spec.Stop
		inflight, _, _ := s.pool.Load(i.ID)
		switch {
		case i.termAt.IsZero() && (inflight == 0 || now.Sub(i.stopAt) > core.Ms(st.DrainMs)):
			if inflight > 0 {
				e.event(s.Name, "warn", i.ID, "남은 요청 %d건을 기다리다 제한 시간 초과", inflight)
			}
			i.termAt = now
			i.h.Terminate()
		case !i.termAt.IsZero() && !i.killed && now.Sub(i.termAt) > core.Ms(st.GraceMs):
			i.killed = true
			e.event(s.Name, "killed", i.ID, "종료 신호를 무시해 강제 종료")
			i.h.Kill()
		}
	}
}

// sync는 요청을 받을 수 있는 인스턴스 목록을 부하 분산기에 알린다.
func (e *Engine) sync(s *service) {
	var t []proxy.Target
	for _, id := range slices.Sorted(maps.Keys(s.inst)) {
		if i := s.inst[id]; i.Phase == core.Ready {
			t = append(t, proxy.Target{ID: i.ID, Addr: i.Addr, Revision: i.Revision, Bad: s.Bad[i.Revision]})
		}
	}
	s.pool.Set(t)
}
