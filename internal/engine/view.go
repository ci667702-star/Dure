package engine

import (
	"maps"
	"slices"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
	"github.com/ci667702-star/Dure/internal/proxy"
)

// View는 어느 한 순간의 전체 모습이다. 화면, CLI, 기록이 모두 이것만 본다.
type View struct {
	At       time.Time     `json:"at"`
	Services []ServiceView `json:"services"`
	Events   []core.Event  `json:"events"`
}

type ServiceView struct {
	Name       string            `json:"name"`
	Replicas   int               `json:"replicas"`
	Phase      core.RolloutPhase `json:"phase"`
	Version    string            `json:"version"`
	Stable     string            `json:"stable"`
	Reason     string            `json:"reason,omitempty"`
	RPS        float64           `json:"rps"`
	ErrRate    float64           `json:"errRate"`
	P95        float64           `json:"p95"`
	Total      int64             `json:"total"`
	Failed     int64             `json:"failed"`
	Restarts   int               `json:"restarts"`
	Rollbacks  int               `json:"rollbacks"`
	RecoveryMs int64             `json:"recoveryMs"`
	Instances  []InstanceView    `json:"instances"`
	Stats      *proxy.Stats      `json:"-"`
}

type InstanceView struct {
	core.Instance
	Inflight int64 `json:"inflight"`
	Total    int64 `json:"total"`
	Errors   int64 `json:"errors"`
	Bad      bool  `json:"bad"`
}

// View는 현재 모습을 복사해 돌려준다. since 이후의 사건만 담는다.
func (e *Engine) View(since int64) (v View, err error) {
	err = e.do(func() error {
		now := e.now()
		v = View{At: now, Services: []ServiceView{}, Events: []core.Event{}}
		for _, ev := range e.events {
			if ev.Seq > since {
				v.Events = append(v.Events, ev)
			}
		}
		for _, name := range slices.Sorted(maps.Keys(e.svcs)) {
			s := e.svcs[name]
			sv := ServiceView{
				Name: name, Replicas: s.Replicas, Phase: s.Phase, Version: s.version(s.Target), Reason: s.Reason,
				Restarts: s.restarts, Rollbacks: s.rollbacks, RecoveryMs: s.lastRecovery.Milliseconds(),
				Instances: []InstanceView{}, Stats: &s.pool.Stats,
			}
			if s.Stable != 0 {
				sv.Stable = s.version(s.Stable)
			}
			sv.RPS, sv.ErrRate, sv.P95 = s.pool.Stats.Recent(now, 3)
			sv.Total, sv.Failed = s.pool.Stats.Totals()
			for _, i := range s.inst {
				iv := InstanceView{Instance: i.Instance, Bad: s.Bad[i.Revision]}
				iv.Inflight, iv.Total, iv.Errors = s.pool.Load(i.ID)
				sv.Instances = append(sv.Instances, iv)
			}
			slices.SortFunc(sv.Instances, func(a, b InstanceView) int {
				if c := a.Started.Compare(b.Started); c != 0 {
					return c
				}
				if a.ID < b.ID {
					return -1
				}
				return 1
			})
			v.Services = append(v.Services, sv)
		}
		return nil
	})
	return
}
