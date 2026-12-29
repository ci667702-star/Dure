package engine

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
	"github.com/ci667702-star/Dure/internal/demoapp"
	"github.com/ci667702-star/Dure/internal/loadgen"
	"github.com/ci667702-star/Dure/internal/runtime"
)

// 가짜가 아니라 진짜 프로세스를 띄워 시험한다. 시험 실행 파일이 예제 앱 역할도 겸한다.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "app" {
		if err := demoapp.Run(); err != nil {
			fmt.Println(err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

func spec(replicas int) core.Spec {
	return core.Spec{
		Name: "web", Version: "v1", Replicas: replicas, Command: []string{"{self}", "app"},
		Env:     map[string]string{"WORK_MS": "10"},
		Health:  core.Health{IntervalMs: 50, TimeoutMs: 200, FailureThreshold: 3, StartupMs: 3000},
		Rollout: core.Rollout{BakeMs: 300, DeadlineMs: 6000},
	}
}

type env struct {
	*Engine
	t   *testing.T
	url string
}

func start(t *testing.T, s core.Spec, st Store) *env {
	t.Helper()
	e, err := New(runtime.NewProcess(), st)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(e.Proxy)
	t.Cleanup(func() { front.Close(); e.Close() })
	v := &env{e, t, front.URL + "/s/web/"}
	v.must(e.Apply(s))
	return v
}

func (e *env) must(err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) svc() ServiceView {
	e.t.Helper()
	v, err := e.View(0)
	e.must(err)
	if len(v.Services) == 0 {
		return ServiceView{}
	}
	return v.Services[0]
}

func count(s ServiceView, version string, ph core.Phase) (n int) {
	for _, i := range s.Instances {
		if i.Version == version && i.Phase == ph {
			n++
		}
	}
	return
}

func (e *env) wait(what string, ok func(ServiceView) bool) ServiceView {
	e.t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if s := e.svc(); ok(s) {
			return s
		}
	}
	v, _ := e.View(0)
	var log strings.Builder
	for _, ev := range v.Events {
		fmt.Fprintf(&log, "\n  %s %-9s %s %s", ev.At.Format("05.000"), ev.Kind, ev.Inst, ev.Msg)
	}
	e.t.Fatalf("시간 초과: %s%s", what, log.String())
	return ServiceView{}
}

func (e *env) steady(version string, n int) ServiceView {
	e.t.Helper()
	return e.wait(fmt.Sprintf("%s %d대 안정", version, n), func(s ServiceView) bool {
		return s.Phase == core.Steady && s.Version == version && len(s.Instances) == n && count(s, version, core.Ready) == n
	})
}

func (e *env) noFailures(l *loadgen.Load) {
	e.t.Helper()
	if r := l.Stop(); r.Failed != 0 || r.Sent < 50 {
		e.t.Errorf("요청 %d건 중 %d건 실패", r.Sent, r.Failed)
	}
}

func TestHealsKilledInstances(t *testing.T) {
	e := start(t, spec(4), Memory{})
	s := e.steady("v1", 4)
	load := loadgen.Start(e.url, 200)
	dead := map[string]bool{}
	for _, i := range s.Instances[:2] {
		dead[i.ID] = true
		e.must(e.Kill(i.ID))
	}
	s = e.wait("새 인스턴스로 교체", func(s ServiceView) bool { return s.Restarts == 2 && count(s, "v1", core.Ready) == 4 })
	for _, i := range s.Instances {
		if dead[i.ID] {
			t.Errorf("죽은 %s가 목록에 남아 있음", i.ID)
		}
	}
	time.Sleep(300 * time.Millisecond)
	e.noFailures(load)
	if e.svc().RecoveryMs <= 0 {
		t.Error("복구 시간이 기록되지 않음")
	}
}

// 막 뜬 인스턴스가 한꺼번에 죽어도 연속 실패로 세어 복구를 미루면 안 된다.
func TestMassDeathDoesNotBackOff(t *testing.T) {
	e := start(t, spec(6), Memory{})
	s := e.steady("v1", 6)
	began := time.Now()
	for _, i := range s.Instances {
		e.must(e.Kill(i.ID))
	}
	e.wait("전부 교체", func(s ServiceView) bool { return s.Restarts == 6 && count(s, "v1", core.Ready) == 6 })
	if d := time.Since(began); d > 2*time.Second {
		t.Errorf("복구에 %v 걸림", d)
	}
}

func TestReplacesHungInstance(t *testing.T) {
	e := start(t, spec(3), Memory{})
	s := e.steady("v1", 3)
	load := loadgen.Start(e.url, 100)
	id := s.Instances[0].ID
	e.must(e.Pause(id))
	e.wait("멈춘 인스턴스 교체", func(s ServiceView) bool {
		for _, i := range s.Instances {
			if i.ID == id {
				return false
			}
		}
		return count(s, "v1", core.Ready) == 3
	})
	e.noFailures(load)
}

func TestRollingUpdateLosesNothing(t *testing.T) {
	e := start(t, spec(3), Memory{})
	e.steady("v1", 3)
	load := loadgen.Start(e.url, 200)
	e.must(e.Deploy("web", "v2", nil))
	e.steady("v2", 3)
	e.noFailures(load)
}

func TestDrainWaitsForSlowRequest(t *testing.T) {
	e := start(t, spec(1), Memory{})
	e.steady("v1", 1)
	got := make(chan string, 1)
	go func() {
		res, err := http.Get(e.url + "?ms=2500")
		if err != nil {
			got <- err.Error()
			return
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		got <- string(b)
	}()
	e.wait("느린 요청 도착", func(s ServiceView) bool { return s.Instances[0].Inflight == 1 })
	e.must(e.Deploy("web", "v2", nil))
	if b := <-got; !strings.Contains(b, `"v1"`) {
		t.Errorf("배포 중이던 요청이 끊김: %q", b)
	}
	e.steady("v2", 1)
}

func TestRollsBack(t *testing.T) {
	for _, c := range []struct{ fault, reason string }{
		{"crash", "죽음"}, {"hang", ""}, {"errors", "오류율"},
	} {
		t.Run(c.fault, func(t *testing.T) {
			sp := spec(3)
			sp.Health.StartupMs = 800
			sp.Rollout.DeadlineMs = 3000
			e := start(t, sp, Memory{})
			e.steady("v1", 3)
			load := loadgen.Start(e.url, 200)
			e.must(e.Deploy("web", "v2", map[string]string{"FAULT": c.fault}))
			lowest := 99
			e.wait("자동 되돌리기", func(s ServiceView) bool {
				lowest = min(lowest, count(s, "v1", core.Ready))
				return s.Rollbacks == 1 && s.Phase == core.Steady && len(s.Instances) == 3
			})
			s := e.steady("v1", 3)
			if !strings.Contains(s.Reason, c.reason) || s.Reason == "" {
				t.Errorf("이유 %q", s.Reason)
			}
			r := load.Stop()
			if c.fault == "errors" {
				if r.Failed == 0 || float64(r.Failed)/float64(r.Sent) > 0.1 {
					t.Errorf("불량 버전 피해가 예상 밖: %d/%d", r.Failed, r.Sent)
				}
			} else if r.Failed != 0 {
				t.Errorf("요청을 못 받는 버전인데 %d/%d건 실패", r.Failed, r.Sent)
			}
			if lowest < 2 {
				t.Errorf("정상 버전이 %d대까지 줄어듦", lowest)
			}
			// 되돌린 뒤에도 다음 배포는 정상으로 돼야 한다
			e.must(e.Deploy("web", "v3", nil))
			e.steady("v3", 3)
		})
	}
}

func TestFirstDeployKeepsTrying(t *testing.T) {
	s := spec(1)
	s.Env = map[string]string{"FAULT": "crash"}
	e := start(t, s, Memory{})
	e.wait("여러 번 재시도", func(s ServiceView) bool { return s.Restarts >= 4 })
	if s := e.svc(); s.Rollbacks != 0 || s.Phase != core.Progressing {
		t.Errorf("되돌릴 곳이 없는데 %+v", s)
	}
	e.must(e.Deploy("web", "v2", nil))
	e.steady("v2", 1)
}

func TestMissingProgram(t *testing.T) {
	s := spec(1)
	s.Command = []string{"/없는/프로그램"}
	e := start(t, s, Memory{})
	time.Sleep(time.Second)
	v, err := e.View(0)
	e.must(err)
	n := 0
	for _, ev := range v.Events {
		if ev.Kind == "crash" {
			n++
		}
	}
	if n < 2 || n > 4 {
		t.Errorf("1초 동안 %d번 시도 (백오프가 동작하면 2~4번)", n)
	}
}

func TestStubbornProcessIsKilled(t *testing.T) {
	s := spec(1)
	s.Env["FAULT"] = "stubborn"
	s.Stop.GraceMs = 300
	e := start(t, s, Memory{})
	e.steady("v1", 1)
	e.must(e.Scale("web", 0))
	e.wait("강제 종료", func(s ServiceView) bool { return len(s.Instances) == 0 })
}

func TestScaleAndDelete(t *testing.T) {
	e := start(t, spec(2), Memory{})
	e.steady("v1", 2)
	load := loadgen.Start(e.url, 150)
	e.must(e.Scale("web", 5))
	e.steady("v1", 5)
	e.must(e.Scale("web", 1))
	e.steady("v1", 1)
	e.noFailures(load)
	e.must(e.Delete("web"))
	e.wait("삭제", func(s ServiceView) bool { return s.Name == "" })
	if err := e.Scale("web", 1); err != ErrNotFound {
		t.Errorf("삭제된 서비스: %v", err)
	}
}

func TestInterruptedDeploy(t *testing.T) {
	e := start(t, spec(3), Memory{})
	e.steady("v1", 3)
	load := loadgen.Start(e.url, 200)
	e.must(e.Deploy("web", "v2", nil))
	e.wait("v2 등장", func(s ServiceView) bool { return count(s, "v2", core.Ready) > 0 })
	e.must(e.Deploy("web", "v3", nil)) // 끝나기 전에 또 배포
	e.wait("v3 등장", func(s ServiceView) bool { return count(s, "v3", core.Ready) > 0 })
	e.must(e.Rollback("web")) // 마음을 바꿔 되돌림. v2가 아니라 검증된 v1로 가야 한다
	e.steady("v1", 3)
	e.noFailures(load)
}

func TestRestoresAfterRestart(t *testing.T) {
	file := File(filepath.Join(t.TempDir(), "s", "state.json"))
	e, err := New(runtime.NewProcess(), file)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Apply(spec(2)); err != nil {
		t.Fatal(err)
	}
	if err := e.Scale("web", 3); err != nil {
		t.Fatal(err)
	}
	e.Close()
	if err := e.Scale("web", 1); err != ErrClosed {
		t.Errorf("종료 뒤 명령: %v", err)
	}

	e2, err := New(runtime.NewProcess(), file)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	(&env{e2, t, ""}).steady("v1", 3)

	if err := os.WriteFile(string(file), []byte(`{"format":1,"serv`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(runtime.NewProcess(), file); err == nil {
		t.Error("깨진 상태 파일을 조용히 받아들임")
	}
}
