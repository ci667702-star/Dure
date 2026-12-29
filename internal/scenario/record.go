package scenario

import (
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/ci667702-star/Dure/internal/engine"
	"github.com/ci667702-star/Dure/internal/loadgen"
)

// Recording은 한 번의 실제 실행을 처음부터 끝까지 남긴 것이다. 데모 페이지가 이것을 재생한다.
type Recording struct {
	RecordedAt string    `json:"recordedAt"`
	RPS        int       `json:"rps"`
	Chapters   []Chapter `json:"chapters"`
	Frames     []Frame   `json:"frames"`
	Events     []REvent  `json:"events"`
	Sent       int       `json:"sent"`   // 부하 발생기가 센 전체 요청
	Failed     int       `json:"failed"` // 부하 발생기가 센 실패
}

type Chapter struct {
	T    float64 `json:"t"`
	Key  string  `json:"key"`
	Name string  `json:"name"`
}

// Frame은 0.2초마다 찍은 모습이다. 파일 크기를 줄이려고 인스턴스는 배열로 적는다.
type Frame struct {
	T     float64  `json:"t"`
	Want  int      `json:"want"`
	Phase string   `json:"phase"`
	Ver   string   `json:"ver"`
	RPS   float64  `json:"rps"`
	Err   float64  `json:"err"`
	P95   float64  `json:"p95"`
	Total int64    `json:"total"`
	Fail  int64    `json:"fail"`
	Inst  [][7]any `json:"inst"` // id, version, phase, inflight, total, errors, bad
}

type REvent struct {
	T    float64 `json:"t"`
	Kind string  `json:"kind"`
	Inst string  `json:"inst,omitempty"`
	Msg  string  `json:"msg"`
}

// Record는 정해진 순서로 고장을 내며 실행 과정을 기록한다.
func Record(out io.Writer) (*Recording, error) {
	b, err := newLab(out, DemoSpec(replicas))
	if err != nil {
		return nil, err
	}
	defer b.close()
	load := loadgen.Start(b.url, rps)
	time.Sleep(4 * time.Second) // 초당 요청 수가 안정될 때까지

	first, err := b.View(0)
	if err != nil {
		return nil, err
	}
	since := first.Events[len(first.Events)-1].Seq
	t0 := time.Now()
	rec := &Recording{RecordedAt: t0.Format(time.RFC3339), RPS: rps}
	at := func(t time.Time) float64 { return math.Round(t.Sub(t0).Seconds()*1000) / 1000 }
	round := func(v, m float64) float64 { return math.Round(v*m) / m }

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for {
			v, err := b.View(since)
			if err != nil {
				return
			}
			for _, e := range v.Events {
				since = e.Seq
				rec.Events = append(rec.Events, REvent{at(e.At), e.Kind, e.Inst, e.Msg})
			}
			s := v.Services[0]
			f := Frame{T: at(v.At), Want: s.Replicas, Phase: string(s.Phase), Ver: s.Version, RPS: round(s.RPS, 10),
				Err: round(s.ErrRate, 1e4), P95: round(s.P95, 10), Total: s.Total, Fail: s.Failed, Inst: [][7]any{}}
			for _, i := range s.Instances {
				f.Inst = append(f.Inst, [7]any{i.ID, i.Version, i.Phase, i.Inflight, i.Total, i.Errors, i.Bad})
			}
			rec.Frames = append(rec.Frames, f)
			select {
			case <-stop:
				return
			case <-t.C:
			}
		}
	})

	var hit []string // 이번 실험에서 고장 낸 인스턴스
	chapter := func(key, name string, act func() error, version string, n int) error {
		fmt.Fprintf(out, "%6.1f초  %s\n", at(time.Now()), name)
		rec.Chapters = append(rec.Chapters, Chapter{at(time.Now()), key, name})
		time.Sleep(1200 * time.Millisecond)
		if err := act(); err != nil {
			return err
		}
		time.Sleep(300 * time.Millisecond)
		// 멈춘 인스턴스는 두레가 알아채기 전까지 정상으로 보인다. 대수만 보면 교체되기도 전에 끝난 줄 안다.
		if _, err := b.wait("고장 낸 인스턴스 교체", func(s engine.ServiceView) bool {
			return !slices.ContainsFunc(s.Instances, func(i engine.InstanceView) bool { return slices.Contains(hit, i.ID) })
		}); err != nil {
			return err
		}
		if _, err := b.steady(version, n); err != nil {
			return err
		}
		time.Sleep(3 * time.Second)
		return nil
	}
	victims := func(n int, f func(string) error) func() error {
		return func() error {
			v, err := b.View(1 << 62)
			if err != nil {
				return err
			}
			for _, i := range v.Services[0].Instances[:n] {
				hit = append(hit, i.ID)
				if err := f(i.ID); err != nil {
					return err
				}
			}
			return nil
		}
	}
	deploy := func(v, fault string) func() error {
		return func() error {
			env := map[string]string{}
			if fault != "" {
				env["FAULT"] = fault
			}
			return b.Deploy("web", v, env)
		}
	}
	for _, c := range []struct {
		key, name string
		act       func() error
		version   string
		n         int
	}{
		{"kill1", "서버 1대 죽이기", victims(1, b.Kill), "v1", 4},
		{"kill3", "3대 동시에 죽이기", victims(3, b.Kill), "v1", 4},
		{"hang", "서버 멈추기", victims(1, b.Pause), "v1", 4},
		{"rolling", "새 버전 배포", deploy("v2", ""), "v2", 4},
		{"crash", "죽는 버전 배포", deploy("v3", "crash"), "v2", 4},
		{"errors", "오류 내는 버전 배포", deploy("v4", "errors"), "v2", 4},
		{"scale", "8대로 늘리기", func() error { return b.Scale("web", 8) }, "v2", 8},
	} {
		if err := chapter(c.key, c.name, c.act, c.version, c.n); err != nil {
			return nil, err
		}
	}
	close(stop)
	wg.Wait()
	x := load.Stop()
	rec.Sent, rec.Failed = x.Sent, x.Failed
	fmt.Fprintf(out, "요청 %d건 중 실패 %d건\n", x.Sent, x.Failed)
	return rec, nil
}
