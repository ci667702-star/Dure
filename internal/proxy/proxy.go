package proxy

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"
	"sync"
	"time"
)

// Proxy는 /s/{서비스}/... 요청을 해당 서비스의 인스턴스로 넘긴다.
type Proxy struct {
	mu    sync.RWMutex
	pools map[string]*Pool
	rp    *httputil.ReverseProxy
	base  http.RoundTripper
}

// 앱에 요청이 전달된 시도의 한계. 전달조차 안 된 시도는 세지 않는다. 앱에 부담을 주지 않았고,
// 여러 대가 한꺼번에 죽었을 때 죽은 곳만 골라 시도하다 포기하는 일을 막기 위해서다.
const maxDelivered = 3

type ctxKey struct{}

// New는 프록시를 만든다.
func New() *Proxy {
	p := &Proxy{pools: map[string]*Pool{}}
	p.base = &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: time.Second}).DialContext,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		DisableCompression:    true,
	}
	p.rp = &httputil.ReverseProxy{
		Transport:     p,
		FlushInterval: -1,
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetXForwarded()
			r.Out.URL.Scheme = "http"
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			if errors.Is(err, errNoBackend) {
				w.Header().Set("Retry-After", "1")
				http.Error(w, "요청을 받을 인스턴스가 없습니다", http.StatusServiceUnavailable)
				return
			}
			http.Error(w, "인스턴스 응답 실패", http.StatusBadGateway)
		},
		ErrorLog: log.New(io.Discard, "", 0),
	}
	return p
}

// Pool은 서비스의 목적지 목록을 돌려준다. 없으면 만든다.
func (p *Proxy) Pool(service string) *Pool {
	p.mu.Lock()
	defer p.mu.Unlock()
	pool := p.pools[service]
	if pool == nil {
		pool = newPool()
		p.pools[service] = pool
	}
	return pool
}

// Remove는 서비스를 없앤다.
func (p *Proxy) Remove(service string) {
	p.mu.Lock()
	delete(p.pools, service)
	p.mu.Unlock()
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, ok := strings.CutPrefix(r.URL.Path, "/s/")
	name, path, _ := strings.Cut(rest, "/")
	p.mu.RLock()
	pool := p.pools[name]
	p.mu.RUnlock()
	if !ok || pool == nil {
		http.Error(w, "없는 서비스입니다", http.StatusNotFound)
		return
	}
	start := time.Now()
	rec := &recorder{ResponseWriter: w}
	r2 := r.Clone(context.WithValue(r.Context(), ctxKey{}, pool))
	r2.URL.Path, r2.URL.RawPath = "/"+path, ""
	defer func() {
		// 응답 도중 인스턴스가 죽으면 ReverseProxy가 ErrAbortHandler로 패닉한다. 실패로 세고 그대로 넘긴다.
		v := recover()
		if r.Context().Err() == nil || v == nil && rec.code != 0 {
			pool.Stats.add(time.Now(), float64(time.Since(start).Microseconds())/1000, v != nil || rec.code >= 500)
		}
		if v != nil {
			panic(v)
		}
	}()
	p.rp.ServeHTTP(rec, r2)
}

var errNoBackend = errors.New("no backend")

// RoundTrip은 인스턴스를 골라 보내고, 다시 보내도 안전한 실패만 다른 인스턴스로 재시도한다.
//
//   - 연결 자체가 안 됐다면: 요청이 전달되지 않았으니 어떤 메서드든 안전하다.
//   - 보낸 뒤 끊겼다면: 이미 처리됐을 수 있으니 GET처럼 여러 번 해도 결과가 같은 요청만 다시 보낸다.
//     POST를 다시 보내면 결제가 두 번 되는 식의 사고가 날 수 있다.
func (p *Proxy) RoundTrip(req *http.Request) (*http.Response, error) {
	pool := req.Context().Value(ctxKey{}).(*Pool)
	tried := map[string]bool{}
	var body *guardedBody
	if req.Body != nil && req.Body != http.NoBody {
		body = &guardedBody{ReadCloser: req.Body}
		defer body.ReadCloser.Close()
	}
	var lastErr error = errNoBackend
	for delivered := 0; delivered < maxDelivered; {
		b := pool.pick(tried)
		if b == nil {
			return nil, lastErr
		}
		tried[b.ID] = true
		out := req.Clone(req.Context())
		out.URL.Host = b.Addr
		if body != nil {
			out.Body = body
		}
		res, err := p.base.RoundTrip(out)
		if err == nil {
			pool.record(b, res.StatusCode >= 500)
			res.Body = &trackedBody{ReadCloser: res.Body, done: func() { b.inflight.Add(-1) }}
			return res, nil
		}
		b.inflight.Add(-1)
		if req.Context().Err() != nil {
			return nil, err // 사용자가 먼저 끊음. 인스턴스 잘못이 아니다
		}
		lastErr = err
		b.suspect.Store(true)
		pool.record(b, true)
		undelivered := dialFailed(err)
		if body != nil && body.used() || !undelivered && !repeatable(req, body) {
			return nil, err
		}
		if !undelivered {
			delivered++
		}
	}
	return nil, lastErr
}

// dialFailed는 연결조차 못 해서 요청이 전달되지 않은 것이 확실한지 본다.
func dialFailed(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

// repeatable은 앱이 이미 처리했더라도 다시 보내도 되는 요청인지 본다.
func repeatable(req *http.Request, body *guardedBody) bool {
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return body == nil
	}
	return false
}

// guardedBody는 재시도할 수 있도록 Transport가 본문을 닫지 못하게 하고, 읽힌 적이 있는지 기억한다.
type guardedBody struct {
	io.ReadCloser
	mu   sync.Mutex
	read bool
}

func (g *guardedBody) Read(b []byte) (int, error) {
	g.mu.Lock()
	g.read = true
	g.mu.Unlock()
	return g.ReadCloser.Read(b)
}
func (g *guardedBody) Close() error { return nil }
func (g *guardedBody) used() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.read
}

// trackedBody는 응답을 끝까지 넘긴 뒤에야 "처리 끝"으로 센다.
type trackedBody struct {
	io.ReadCloser
	once sync.Once
	done func()
}

func (t *trackedBody) Close() error {
	err := t.ReadCloser.Close()
	t.once.Do(t.done)
	return err
}

type recorder struct {
	http.ResponseWriter
	code int
}

func (r *recorder) WriteHeader(c int) {
	if c >= 200 && r.code == 0 {
		r.code = c
	}
	r.ResponseWriter.WriteHeader(c)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.code == 0 {
		r.code = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
