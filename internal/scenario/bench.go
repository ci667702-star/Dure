// Package scenario는 실제 프로세스에 부하를 걸고 고장을 내며 결과를 잰다.
package scenario

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
	"github.com/ci667702-star/Dure/internal/engine"
	"github.com/ci667702-star/Dure/internal/loadgen"
	"github.com/ci667702-star/Dure/internal/runtime"
)

// DemoSpec은 예제 앱을 돌리는 서비스 선언이다. 시간 설정은 모두 기본값을 쓴다.
func DemoSpec(replicas int) core.Spec {
	return core.Spec{Name: "web", Version: "v1", Replicas: replicas, Command: []string{"{self}", "app"}}
}

type lab struct {
	*engine.Engine
	url string
	srv *http.Server
	out io.Writer
}

func newLab(out io.Writer, s core.Spec) (*lab, error) {
	e, err := engine.New(runtime.NewProcess(), engine.Memory{})
	if err != nil {
		return nil, err
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		e.Close()
		return nil, err
	}
	b := &lab{e, "http://" + l.Addr().String() + "/s/web/", &http.Server{Handler: e.Proxy}, out}
	go func() { _ = b.srv.Serve(l) }()
	if err := e.Apply(s); err != nil {
		b.close()
		return nil, err
	}
	if _, err := b.steady(s.Version, s.Replicas); err != nil {
		b.close()
		return nil, err
	}
	return b, nil
}

func (b *lab) close() { b.Engine.Close(); b.srv.Close() }

func (b *lab) wait(what string, ok func(engine.ServiceView) bool) (engine.ServiceView, error) {
	for end := time.Now().Add(60 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		v, err := b.View(1 << 62)
		if err != nil {
			return engine.ServiceView{}, err
		}
		if ok(v.Services[0]) {
			return v.Services[0], nil
		}
	}
	return engine.ServiceView{}, fmt.Errorf("시간 초과: %s", what)
}

func (b *lab) steady(version string, n int) (engine.ServiceView, error) {
	return b.wait(version+" 안정", func(s engine.ServiceView) bool {
		ready := 0
		for _, i := range s.Instances {
			if i.Phase == core.Ready && i.Version == version {
				ready++
			}
		}
		return s.Phase == core.Steady && ready == n && len(s.Instances) == n
	})
}

// Result는 한 실험의 결과다.
type Result struct {
	Key      string    `json:"key"`
	Name     string    `json:"name"`
	Trials   int       `json:"trials"`
	Seconds  []float64 `json:"seconds"` // 시도마다 걸린 시간
	Median   float64   `json:"median"`
	Max      float64   `json:"max"`
	Requests int       `json:"requests"`
	Failed   int       `json:"failed"`
	P99      float64   `json:"p99ms"`
	Worst    float64   `json:"worstMs"` // 가장 오래 걸린 요청 하나
}

const (
	replicas = 4
	rps      = 200

	brief = 500 * time.Millisecond
	// 고장 실험 사이에는 새 인스턴스가 "제대로 뜬 것"(10초)으로 인정될 때까지 쉰다.
	// 쉬지 않으면 두레가 일부러 늦추는 시간(백오프)까지 복구 시간에 섞인다.
	calm = 11 * time.Second
)

// Bench는 실험마다 새 환경을 만들고 trials번 되풀이한다.
func Bench(out io.Writer, trials int) ([]Result, error) {
	var results []Result
	run := func(key, name string, s core.Spec, rest time.Duration, step func(b *lab, n int) error) error {
		fmt.Fprintf(out, "%s ×%d\n", name, trials)
		b, err := newLab(out, s)
		if err != nil {
			return err
		}
		defer b.close()
		load := loadgen.Start(b.url, rps)
		time.Sleep(time.Second)
		r := Result{Key: key, Name: name, Trials: trials}
		for n := range trials {
			t := time.Now()
			if err := step(b, n); err != nil {
				load.Stop()
				return fmt.Errorf("%s: %w", name, err)
			}
			r.Seconds = append(r.Seconds, float64(time.Since(t).Milliseconds())/1000)
			time.Sleep(rest)
		}
		x := load.Stop()
		r.Requests, r.Failed, r.P99 = x.Sent, x.Failed, loadgen.Percentile(x.Latency, 0.99)
		r.Worst = slices.Max(x.Latency)
		r.Median, r.Max = loadgen.Percentile(r.Seconds, 0.5), slices.Max(r.Seconds)
		fmt.Fprintf(out, "  중앙값 %.2f초, 최대 %.2f초, 요청 %d건 중 실패 %d건, p99 %.0fms, 최악 %.0fms\n", r.Median, r.Max, r.Requests, r.Failed, r.P99, r.Worst)
		results = append(results, r)
		return nil
	}

	gone := func(b *lab, ids ...string) error {
		_, err := b.wait("교체", func(s engine.ServiceView) bool {
			ready := 0
			for _, i := range s.Instances {
				if slices.Contains(ids, i.ID) {
					return false
				}
				if i.Phase == core.Ready {
					ready++
				}
			}
			return ready == replicas
		})
		return err
	}
	hit := func(f func(*lab, string) error, n int) func(*lab, int) error {
		return func(b *lab, _ int) error {
			v, err := b.View(1 << 62)
			if err != nil {
				return err
			}
			var ids []string
			for _, i := range v.Services[0].Instances[:n] {
				ids = append(ids, i.ID)
				if err := f(b, i.ID); err != nil {
					return err
				}
			}
			return gone(b, ids...)
		}
	}
	kill := func(b *lab, id string) error { return b.Kill(id) }
	pause := func(b *lab, id string) error { return b.Pause(id) }
	good := func(b *lab, n int) error {
		v := fmt.Sprintf("v%d", n+2)
		if err := b.Deploy("web", v, nil); err != nil {
			return err
		}
		_, err := b.steady(v, replicas)
		return err
	}
	faulty := func(fault string) func(*lab, int) error {
		return func(b *lab, n int) error {
			if err := b.Deploy("web", fmt.Sprintf("bad%d", n+1), map[string]string{"FAULT": fault}); err != nil {
				return err
			}
			_, err := b.steady("v1", replicas)
			return err
		}
	}
	recreate := DemoSpec(replicas)
	recreate.Rollout = core.Rollout{MaxUnavailable: replicas}

	for _, x := range []struct {
		key, name string
		spec      core.Spec
		rest      time.Duration
		step      func(*lab, int) error
	}{
		{"kill1", "4대 중 1대 kill -9", DemoSpec(replicas), calm, hit(kill, 1)},
		{"kill3", "4대 중 3대 동시에 kill -9", DemoSpec(replicas), calm, hit(kill, 3)},
		{"hang", "4대 중 1대 멈춤(SIGSTOP)", DemoSpec(replicas), calm, hit(pause, 1)},
		{"rolling", "무중단 배포", DemoSpec(replicas), brief, good},
		{"recreate", "비교: 한꺼번에 내리고 새로 띄우는 배포", recreate, brief, good},
		{"crash", "시작하자마자 죽는 버전 배포", DemoSpec(replicas), brief, faulty("crash")},
		{"errors", "요청의 40%가 500인 버전 배포", DemoSpec(replicas), brief, faulty("errors")},
	} {
		if err := run(x.key, x.name, x.spec, x.rest, x.step); err != nil {
			return results, err
		}
	}
	return results, nil
}
