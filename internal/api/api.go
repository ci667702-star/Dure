// Package api는 관제 화면과 CLI가 쓰는 HTTP API다.
package api

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
	"github.com/ci667702-star/Dure/internal/engine"
)

//go:embed dashboard.html
var dashboard []byte

// Handler는 API와 화면을 제공한다.
// demo는 화면에 고장 내기 버튼을 보일지 정한다.
func Handler(e *engine.Engine, demo bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(dashboard)
	})
	mux.HandleFunc("GET /api/info", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, map[string]bool{"demo": demo}, nil)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) {
		v, err := e.View(0)
		reply(w, v, err)
	})
	mux.HandleFunc("GET /api/stream", func(w http.ResponseWriter, r *http.Request) { stream(e, w, r) })
	mux.HandleFunc("POST /api/services", func(w http.ResponseWriter, r *http.Request) {
		var spec core.Spec
		if read(w, r, &spec) {
			reply(w, nil, e.Apply(spec))
		}
	})
	mux.HandleFunc("DELETE /api/services/{name}", func(w http.ResponseWriter, r *http.Request) {
		reply(w, nil, e.Delete(r.PathValue("name")))
	})
	mux.HandleFunc("POST /api/services/{name}/scale", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Replicas *int `json:"replicas"`
		}
		if !read(w, r, &in) {
			return
		}
		if in.Replicas == nil {
			reply(w, nil, errors.New("replicas가 필요합니다"))
			return
		}
		reply(w, nil, e.Scale(r.PathValue("name"), *in.Replicas))
	})
	mux.HandleFunc("POST /api/services/{name}/deploy", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Version string            `json:"version"`
			Env     map[string]string `json:"env"`
		}
		if read(w, r, &in) {
			reply(w, nil, e.Deploy(r.PathValue("name"), in.Version, in.Env))
		}
	})
	mux.HandleFunc("POST /api/services/{name}/rollback", func(w http.ResponseWriter, r *http.Request) {
		reply(w, nil, e.Rollback(r.PathValue("name")))
	})
	mux.HandleFunc("POST /api/instances/{id}/kill", func(w http.ResponseWriter, r *http.Request) {
		reply(w, nil, e.Kill(r.PathValue("id")))
	})
	mux.HandleFunc("POST /api/instances/{id}/pause", func(w http.ResponseWriter, r *http.Request) {
		reply(w, nil, e.Pause(r.PathValue("id")))
	})
	mux.HandleFunc("GET /api/instances/{id}/logs", func(w http.ResponseWriter, r *http.Request) {
		l, err := e.Logs(r.PathValue("id"))
		reply(w, map[string][]string{"lines": l}, err)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) { metrics(e, w) })
	return guard(mux)
}

// guard는 다른 웹사이트가 사용자의 브라우저를 통해 이 API를 부르는 것을 막는다.
// 이 API는 프로그램을 실행할 수 있으므로, 로컬에서만 연다고 해도 두 가지 공격이 남는다.
//
//   - CSRF: 악성 페이지가 http://127.0.0.1:7070 으로 요청을 보냄 → Origin이 다르면 거부
//   - DNS 리바인딩: 악성 도메인이 127.0.0.1을 가리키게 함 → Host가 IP나 localhost가 아니면 거부
func guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if host != "localhost" && net.ParseIP(strings.Trim(host, "[]")) == nil {
			http.Error(w, "허용되지 않은 Host", http.StatusForbidden)
			return
		}
		if o := r.Header.Get("Origin"); o != "" {
			if u, err := url.Parse(o); err != nil || u.Host != r.Host {
				http.Error(w, "다른 사이트에서 온 요청", http.StatusForbidden)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func read(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields() // 오타 난 설정이 조용히 무시되지 않게 한다
	if err := d.Decode(v); err != nil {
		reply(w, nil, fmt.Errorf("JSON을 읽을 수 없습니다: %w", err))
		return false
	}
	return true
}

func reply(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err != nil {
		code := http.StatusBadRequest
		switch {
		case errors.Is(err, engine.ErrNotFound):
			code = http.StatusNotFound
		case errors.Is(err, engine.ErrClosed):
			code = http.StatusServiceUnavailable
		}
		w.WriteHeader(code)
		v = map[string]string{"error": err.Error()}
	}
	if v == nil {
		v = map[string]bool{"ok": true}
	}
	_ = json.NewEncoder(w).Encode(v)
}

// stream은 0.2초마다 상태를 밀어 보낸다(Server-Sent Events).
func stream(e *engine.Engine, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	rc := http.NewResponseController(w)
	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	var since int64
	for {
		v, err := e.View(since)
		if err != nil {
			return
		}
		if n := len(v.Events); n > 0 {
			since = v.Events[n-1].Seq
		}
		b, _ := json.Marshal(v)
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil || rc.Flush() != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-t.C:
		}
	}
}

func metrics(e *engine.Engine, w http.ResponseWriter) {
	v, err := e.View(0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	each := func(name, kind string, f func(engine.ServiceView)) {
		fmt.Fprintf(w, "# TYPE %s %s\n", name, kind)
		for _, s := range v.Services {
			f(s)
		}
	}
	each("dure_requests_total", "counter", func(s engine.ServiceView) {
		fmt.Fprintf(w, "dure_requests_total{service=%q,result=\"ok\"} %d\n", s.Name, s.Total-s.Failed)
		fmt.Fprintf(w, "dure_requests_total{service=%q,result=\"error\"} %d\n", s.Name, s.Failed)
	})
	each("dure_request_duration_seconds", "histogram", func(s engine.ServiceView) {
		n, sum := s.Stats.Histogram(func(le float64, c int64) {
			fmt.Fprintf(w, "dure_request_duration_seconds_bucket{service=%q,le=\"%g\"} %d\n", s.Name, le/1000, c)
		})
		fmt.Fprintf(w, "dure_request_duration_seconds_bucket{service=%q,le=\"+Inf\"} %d\n", s.Name, n)
		fmt.Fprintf(w, "dure_request_duration_seconds_sum{service=%q} %g\n", s.Name, sum/1000)
		fmt.Fprintf(w, "dure_request_duration_seconds_count{service=%q} %d\n", s.Name, n)
	})
	each("dure_instances", "gauge", func(s engine.ServiceView) {
		n := map[core.Phase]int{}
		for _, i := range s.Instances {
			n[i.Phase]++
		}
		for _, p := range []core.Phase{core.Starting, core.Ready, core.Unready, core.Stopping} {
			fmt.Fprintf(w, "dure_instances{service=%q,phase=%q} %d\n", s.Name, p, n[p])
		}
	})
	each("dure_replicas_desired", "gauge", func(s engine.ServiceView) {
		fmt.Fprintf(w, "dure_replicas_desired{service=%q} %d\n", s.Name, s.Replicas)
	})
	each("dure_restarts_total", "counter", func(s engine.ServiceView) {
		fmt.Fprintf(w, "dure_restarts_total{service=%q} %d\n", s.Name, s.Restarts)
	})
	each("dure_rollbacks_total", "counter", func(s engine.ServiceView) {
		fmt.Fprintf(w, "dure_rollbacks_total{service=%q} %d\n", s.Name, s.Rollbacks)
	})
}
