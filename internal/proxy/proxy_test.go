package proxy

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func deadAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func setup(t *testing.T, h http.HandlerFunc) (*Proxy, *Pool, *httptest.Server, string) {
	app := httptest.NewServer(h)
	t.Cleanup(app.Close)
	p := New()
	front := httptest.NewServer(p)
	t.Cleanup(front.Close)
	return p, p.Pool("web"), front, app.Listener.Addr().String()
}

func TestRetriesDeadInstance(t *testing.T) {
	var got atomic.Int64
	_, pool, front, addr := setup(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.Method == "POST" && string(b) != "order" {
			t.Errorf("재시도하며 본문이 바뀜: %q", b)
		}
		got.Add(1)
	})
	for _, method := range []string{"GET", "POST"} {
		for range 20 {
			// 매번 새로 등록해 죽은 쪽이 다시 뽑히게 한다
			pool.Set([]Target{{ID: "dead", Addr: deadAddr(t)}, {ID: "ok", Addr: addr}})
			pool.Healthy("dead")
			var body io.Reader
			if method == "POST" {
				body = strings.NewReader("order")
			}
			req, _ := http.NewRequest(method, front.URL+"/s/web/x", body)
			res, err := http.DefaultClient.Do(req)
			if err != nil || res.StatusCode != 200 {
				t.Fatalf("%s: %v %v", method, res, err)
			}
			res.Body.Close()
		}
	}
	if got.Load() != 40 {
		t.Errorf("앱이 받은 요청 %d건, 기대값 40건", got.Load())
	}
}

// 여러 대가 한꺼번에 죽어도 한 대만 살아 있으면 찾아가야 한다.
func TestFindsOnlySurvivor(t *testing.T) {
	_, pool, front, addr := setup(t, func(http.ResponseWriter, *http.Request) {})
	for range 20 {
		list := []Target{{ID: "ok", Addr: addr}}
		for _, id := range []string{"d1", "d2", "d3", "d4", "d5", "d6"} {
			list = append(list, Target{ID: id, Addr: deadAddr(t)})
			pool.Forget(id)
		}
		pool.Set(list)
		res, err := http.Get(front.URL + "/s/web/")
		if err != nil || res.StatusCode != 200 {
			t.Fatalf("살아 있는 인스턴스를 못 찾음: %v %v", res, err)
		}
		res.Body.Close()
	}
}

// 이미 전달된 POST를 다시 보내면 같은 주문이 두 번 처리될 수 있다.
func TestNeverRepeatsDeliveredPost(t *testing.T) {
	var got atomic.Int64
	hijack := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		got.Add(1)
		c, _, _ := w.(http.Hijacker).Hijack()
		c.Close() // 받은 뒤 응답 없이 죽음
	}
	_, pool, front, addr := setup(t, hijack)
	pool.Set([]Target{{ID: "a", Addr: addr}, {ID: "b", Addr: addr}, {ID: "c", Addr: addr}})

	for _, body := range []string{"order", ""} {
		got.Store(0)
		res, err := http.Post(front.URL+"/s/web/", "text/plain", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 502 || got.Load() != 1 {
			t.Errorf("POST %q: 상태 %d, 전달 %d번 (기대값 502, 1번)", body, res.StatusCode, got.Load())
		}
	}
	got.Store(0)
	res, _ := http.Get(front.URL + "/s/web/")
	res.Body.Close()
	if got.Load() != 3 {
		t.Errorf("GET은 다른 인스턴스로 재시도해야 한다: %d번", got.Load())
	}
}

func TestNoBackend(t *testing.T) {
	_, _, front, _ := setup(t, nil)
	res, _ := http.Get(front.URL + "/s/web/")
	res.Body.Close()
	if res.StatusCode != 503 || res.Header.Get("Retry-After") == "" {
		t.Errorf("상태 %d", res.StatusCode)
	}
	res, _ = http.Get(front.URL + "/s/nope/")
	res.Body.Close()
	if res.StatusCode != 404 {
		t.Errorf("없는 서비스: 상태 %d", res.StatusCode)
	}
}

func TestInflightTracksRemovedInstance(t *testing.T) {
	release := make(chan struct{})
	_, pool, front, addr := setup(t, func(w http.ResponseWriter, r *http.Request) { <-release })
	pool.Set([]Target{{ID: "a", Addr: addr}})
	done := make(chan int)
	go func() {
		res, err := http.Get(front.URL + "/s/web/")
		if err != nil {
			done <- 0
			return
		}
		res.Body.Close()
		done <- res.StatusCode
	}()
	until(t, func() bool { n, _, _ := pool.Load("a"); return n == 1 })
	pool.Set(nil) // 새 요청은 끊지만 처리 중인 요청은 살아 있어야 한다
	if n, _, _ := pool.Load("a"); n != 1 {
		t.Fatalf("목록에서 빠지자 처리 중 수가 %d가 됨", n)
	}
	close(release)
	if c := <-done; c != 200 {
		t.Errorf("처리 중이던 요청이 %d로 끝남", c)
	}
	until(t, func() bool { n, _, _ := pool.Load("a"); return n == 0 })
}

func TestAvoidsBadRevision(t *testing.T) {
	p := newPool()
	p.Set([]Target{{ID: "good", Revision: 1}, {ID: "bad", Revision: 2, Bad: true}})
	for range 100 {
		if b := p.pick(nil); b.ID != "good" {
			t.Fatal("정상 인스턴스가 있는데 불량 버전을 골랐다")
		}
	}
	p.Set([]Target{{ID: "bad", Revision: 2, Bad: true}})
	if b := p.pick(nil); b == nil || b.ID != "bad" {
		t.Fatal("불량 버전밖에 없으면 그것이라도 써야 한다")
	}
}

func TestPrefersIdle(t *testing.T) {
	p := newPool()
	p.Set([]Target{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}})
	for range 400 { // 아무것도 끝나지 않는 상황에서 고르게 쌓이는지
		p.pick(nil)
	}
	for id := range p.known {
		if n, _, _ := p.Load(id); n < 90 || n > 110 {
			t.Errorf("%s: %d건 (기대값 약 100건)", id, n)
		}
	}
}

func TestConcurrentSetAndPick(t *testing.T) {
	p := newPool()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 2000 {
				if b := p.pick(nil); b != nil {
					p.record(b, false)
					b.inflight.Add(-1)
				}
			}
		})
	}
	for i := range 500 {
		p.Set([]Target{{ID: "a"}, {ID: string(rune('b' + i%5))}})
	}
	wg.Wait()
	for id := range p.known {
		if n, _, _ := p.Load(id); n != 0 {
			t.Errorf("%s: 처리 중 %d건이 남음", id, n)
		}
	}
}

func TestStats(t *testing.T) {
	var s Stats
	now := time.Unix(1000, 0)
	for i := range 100 {
		s.add(now, float64(i), i < 10)
	}
	rps, errRate, p95 := s.Recent(now.Add(time.Second), 1)
	if rps != 100 || errRate != 0.1 || p95 < 90 || p95 > 100 {
		t.Errorf("rps=%v errRate=%v p95=%v", rps, errRate, p95)
	}
	if rps, _, _ := s.Recent(now.Add(2*keep*time.Second), 3); rps != 0 {
		t.Errorf("오래된 기록이 되살아남: %v", rps)
	}
}

func until(t *testing.T, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("시간 초과")
}
