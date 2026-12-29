// Package proxy는 요청을 살아 있는 인스턴스에만 나눠 보낸다.
package proxy

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
)

// Target은 엔진이 넘겨주는 "요청을 보내도 되는 곳"이다.
type Target struct {
	ID       string
	Addr     string
	Revision int
	Bad      bool // 불량 판정된 버전. 다른 곳이 없을 때만 쓴다
}

type backend struct {
	ID, Addr string // 만든 뒤 바뀌지 않으므로 잠금 없이 읽어도 된다
	Revision int
	bad      atomic.Bool
	inflight atomic.Int64
	total    atomic.Int64
	errors   atomic.Int64
	suspect  atomic.Bool // 방금 연결에 실패함. 헬스체크를 다시 통과할 때까지 제외
}

// Pool은 서비스 하나의 목적지 목록과 통계다.
type Pool struct {
	mu    sync.RWMutex
	live  []*backend          // 새 요청을 받는 곳
	known map[string]*backend // 내려가는 중이라 새 요청은 안 받지만 처리 중인 요청이 남은 곳 포함
	revs  map[int]*RevCount
	Stats Stats
}

// RevCount는 리비전별 누적 결과다. 새 버전의 오류율을 판단할 때 쓴다.
type RevCount struct{ Requests, Errors int }

func newPool() *Pool { return &Pool{known: map[string]*backend{}, revs: map[int]*RevCount{}} }

// Set은 새 요청을 받을 목적지를 바꾼다. 빠진 곳의 처리 중인 요청은 계속된다.
func (p *Pool) Set(targets []Target) {
	p.mu.Lock()
	defer p.mu.Unlock()
	live := make([]*backend, 0, len(targets))
	for _, t := range targets {
		b := p.known[t.ID]
		if b == nil {
			b = &backend{ID: t.ID, Addr: t.Addr, Revision: t.Revision}
			p.known[t.ID] = b
		}
		b.bad.Store(t.Bad)
		live = append(live, b)
	}
	p.live = live
}

// Forget은 끝난 인스턴스의 기록을 지운다.
func (p *Pool) Forget(id string) {
	p.mu.Lock()
	delete(p.known, id)
	p.mu.Unlock()
}

// Healthy는 헬스체크를 통과한 인스턴스의 의심을 푼다.
func (p *Pool) Healthy(id string) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if b := p.known[id]; b != nil {
		b.suspect.Store(false)
	}
}

// Load는 인스턴스의 처리 중·누적·오류 요청 수다.
func (p *Pool) Load(id string) (inflight, total, errs int64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if b := p.known[id]; b != nil {
		return b.inflight.Load(), b.total.Load(), b.errors.Load()
	}
	return 0, 0, 0
}

// Rev는 리비전의 누적 결과다.
func (p *Pool) Rev(n int) RevCount {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if c := p.revs[n]; c != nil {
		return *c
	}
	return RevCount{}
}

// pick은 후보 둘을 무작위로 뽑아 덜 바쁜 쪽을 고른다(power of two choices).
// 전부 비교하는 것보다 싸고, 모두가 한 대로 몰리는 현상도 없다.
//
// inflight를 읽기 잠금 안에서 올리는 것이 중요하다. 그래야 Set으로 목록에서 빠진 뒤에
// 뒤늦게 요청이 늘어나는 일이 없어서, "inflight가 0이면 내려도 된다"가 항상 성립한다.
func (p *Pool) pick(tried map[string]bool) *backend {
	p.mu.RLock()
	defer p.mu.RUnlock()
	// 좋은 순서: 정상 → 불량 버전 → 방금 실패한 곳
	var tiers [3][]*backend
	for _, b := range p.live {
		switch {
		case tried[b.ID]:
		case b.suspect.Load():
			tiers[2] = append(tiers[2], b)
		case b.bad.Load():
			tiers[1] = append(tiers[1], b)
		default:
			tiers[0] = append(tiers[0], b)
		}
	}
	for _, c := range tiers {
		if len(c) == 0 {
			continue
		}
		i := rand.IntN(len(c))
		b := c[i]
		if len(c) > 1 {
			j := (i + 1 + rand.IntN(len(c)-1)) % len(c)
			if c[j].inflight.Load() < b.inflight.Load() {
				b = c[j]
			}
		}
		b.inflight.Add(1)
		return b
	}
	return nil
}

func (p *Pool) record(b *backend, failed bool) {
	b.total.Add(1)
	if failed {
		b.errors.Add(1)
	}
	p.mu.Lock()
	c := p.revs[b.Revision]
	if c == nil {
		c = &RevCount{}
		p.revs[b.Revision] = c
	}
	c.Requests++
	if failed {
		c.Errors++
	}
	p.mu.Unlock()
}
