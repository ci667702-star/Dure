package proxy

import (
	"sync"
	"time"
)

// 응답 시간 구간의 위쪽 경계(ms). 히스토그램이라 요청이 많아도 메모리가 일정하다.
var bounds = [...]float64{1, 2, 3, 5, 7, 10, 15, 20, 30, 40, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 2000, 5000}

const keep = 60 // 최근 몇 초를 기억할지

type bucket struct {
	sec       int64
	req, errs int
	hist      [len(bounds) + 1]int
}

// Stats는 서비스 전체의 누적 수와 최근 1분의 초별 기록이다.
type Stats struct {
	mu            sync.Mutex
	total, failed int64
	sum           float64
	hist          [len(bounds) + 1]int64
	ring          [keep]bucket
}

func (s *Stats) add(now time.Time, ms float64, failed bool) {
	i := 0
	for i < len(bounds) && ms > bounds[i] {
		i++
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := &s.ring[now.Unix()%keep]
	if b.sec != now.Unix() {
		*b = bucket{sec: now.Unix()}
	}
	b.req++
	b.hist[i]++
	s.total++
	s.sum += ms
	s.hist[i]++
	if failed {
		b.errs++
		s.failed++
	}
}

// Totals는 지금까지의 요청 수와 실패 수다.
func (s *Stats) Totals() (total, failed int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total, s.failed
}

// Recent는 직전 n초(진행 중인 1초 제외)의 초당 요청 수, 오류 비율, p95 응답 시간이다.
func (s *Stats) Recent(now time.Time, n int) (rps, errRate, p95 float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var req, errs int
	var hist [len(bounds) + 1]int
	for k := 1; k <= n; k++ {
		sec := now.Unix() - int64(k)
		b := s.ring[sec%keep]
		if b.sec != sec {
			continue
		}
		req += b.req
		errs += b.errs
		for i, c := range b.hist {
			hist[i] += c
		}
	}
	if req == 0 {
		return 0, 0, 0
	}
	return float64(req) / float64(n), float64(errs) / float64(req), quantile(hist[:], req, 0.95)
}

// quantile은 구간 안에서 고르게 퍼져 있다고 보고 값을 추정한다.
func quantile(hist []int, total int, q float64) float64 {
	rank, seen := q*float64(total), 0.0
	for i, c := range hist {
		if c > 0 && seen+float64(c) >= rank {
			if i == len(bounds) {
				return bounds[i-1]
			}
			lo := 0.0
			if i > 0 {
				lo = bounds[i-1]
			}
			return lo + (bounds[i]-lo)*(rank-seen)/float64(c)
		}
		seen += float64(c)
	}
	return 0
}

// Histogram은 Prometheus 형식 출력용 누적 분포다.
func (s *Stats) Histogram(each func(le float64, cumulative int64)) (count int64, sumMs float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var c int64
	for i, b := range bounds {
		c += s.hist[i]
		each(b, c)
	}
	return s.total, s.sum
}
