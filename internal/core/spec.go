// Package core는 모든 계층이 함께 쓰는 데이터 타입을 정의한다. 동작은 없다.
package core

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Spec은 사용자가 선언하는 "원하는 상태"다.
type Spec struct {
	Name     string            `json:"name"`
	Version  string            `json:"version"`
	Replicas int               `json:"replicas"`
	Command  []string          `json:"command"`
	Env      map[string]string `json:"env,omitempty"`
	Health   Health            `json:"health"`
	Rollout  Rollout           `json:"rollout"`
	Stop     Stop              `json:"stop"`
}

// Health는 인스턴스가 요청을 받아도 되는지 확인하는 방법이다.
type Health struct {
	Path             string `json:"path"`
	IntervalMs       int    `json:"intervalMs"`
	TimeoutMs        int    `json:"timeoutMs"`
	FailureThreshold int    `json:"failureThreshold"`
	StartupMs        int    `json:"startupMs"`
}

// Rollout은 새 버전으로 바꾸는 속도와, 실패로 판단하는 기준이다.
type Rollout struct {
	MaxSurge       int     `json:"maxSurge"`       // 목표 대수보다 더 띄워도 되는 수
	MaxUnavailable int     `json:"maxUnavailable"` // 목표 대수보다 모자라도 되는 수
	BakeMs         int     `json:"bakeMs"`         // 새 인스턴스를 믿기 전에 지켜보는 시간
	DeadlineMs     int     `json:"deadlineMs"`     // 진전 없이 기다리는 한계
	MaxCrashes     int     `json:"maxCrashes"`     // 새 버전이 이만큼 죽으면 실패
	MaxErrorRate   float64 `json:"maxErrorRate"`   // 새 버전의 5xx 비율 한계 (0~1)
	MinRequests    int     `json:"minRequests"`    // 오류율을 판단하기 위한 최소 요청 수
}

// Stop은 인스턴스를 내릴 때의 절차다.
type Stop struct {
	DrainMs int `json:"drainMs"` // 처리 중인 요청을 기다리는 한계
	GraceMs int `json:"graceMs"` // 종료 신호 뒤 강제 종료까지의 시간
}

var nameRE = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)

// Normalize는 빈 값을 기본값으로 채우고 말이 안 되는 값을 거부한다.
func (s *Spec) Normalize() error {
	def := func(p *int, v int) {
		if *p == 0 {
			*p = v
		}
	}
	if s.Health.Path == "" {
		s.Health.Path = "/healthz"
	}
	def(&s.Health.IntervalMs, 250)
	def(&s.Health.TimeoutMs, 500)
	def(&s.Health.FailureThreshold, 3)
	def(&s.Health.StartupMs, 5000)
	if s.Rollout.MaxSurge == 0 && s.Rollout.MaxUnavailable == 0 {
		s.Rollout.MaxSurge = 1
	}
	def(&s.Rollout.BakeMs, 1500)
	def(&s.Rollout.DeadlineMs, 15000)
	def(&s.Rollout.MaxCrashes, 3)
	def(&s.Rollout.MinRequests, 20)
	if s.Rollout.MaxErrorRate == 0 {
		s.Rollout.MaxErrorRate = 0.05
	}
	def(&s.Stop.DrainMs, 5000)
	def(&s.Stop.GraceMs, 3000)

	var errs []error
	bad := func(cond bool, f string, a ...any) {
		if cond {
			errs = append(errs, fmt.Errorf(f, a...))
		}
	}
	bad(!nameRE.MatchString(s.Name), "name %q: 소문자로 시작하고 소문자·숫자·하이픈만 쓸 수 있다", s.Name)
	bad(s.Version == "", "version이 비어 있다")
	bad(len(s.Command) == 0, "command가 비어 있다")
	bad(s.Replicas < 0 || s.Replicas > 50, "replicas는 0~50이어야 한다: %d", s.Replicas)
	bad(s.Health.Path[0] != '/', "health.path는 /로 시작해야 한다")
	bad(s.Rollout.MaxErrorRate < 0 || s.Rollout.MaxErrorRate > 1, "rollout.maxErrorRate는 0~1이어야 한다")
	for _, v := range []int{s.Health.IntervalMs, s.Health.TimeoutMs, s.Health.FailureThreshold, s.Health.StartupMs,
		s.Rollout.MaxSurge, s.Rollout.MaxUnavailable, s.Rollout.BakeMs, s.Rollout.DeadlineMs, s.Rollout.MaxCrashes,
		s.Rollout.MinRequests, s.Stop.DrainMs, s.Stop.GraceMs} {
		if v < 0 {
			errs = append(errs, errors.New("시간과 개수에는 음수를 쓸 수 없다"))
			break
		}
	}
	return errors.Join(errs...)
}

// Ms는 밀리초 정수를 Duration으로 바꾼다.
func Ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }
