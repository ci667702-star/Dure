package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ci667702-star/Dure/internal/demoapp"
	"github.com/ci667702-star/Dure/internal/engine"
	"github.com/ci667702-star/Dure/internal/runtime"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "app" {
		_ = demoapp.Run()
		return
	}
	os.Exit(m.Run())
}

func setup(t *testing.T) *httptest.Server {
	e, err := engine.New(runtime.NewProcess(), engine.Memory{})
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(Handler(e, true))
	t.Cleanup(func() { e.Close(); s.Close() })
	return s
}

func send(t *testing.T, method, url, body string, edit func(*http.Request)) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if edit != nil {
		edit(req)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

const web = `{"name":"web","version":"v1","replicas":2,"command":["{self}","app"]}`

func TestRejectsOtherSites(t *testing.T) {
	s := setup(t)
	for name, c := range map[string]struct {
		edit func(*http.Request)
		want int
	}{
		"CLI(출처 없음)": {nil, 200},
		"같은 화면":      {func(r *http.Request) { r.Header.Set("Origin", s.URL) }, 200},
		"악성 사이트":     {func(r *http.Request) { r.Header.Set("Origin", "https://evil.example") }, 403},
		"출처를 숨긴 페이지": {func(r *http.Request) { r.Header.Set("Origin", "null") }, 403},
		"DNS 리바인딩":   {func(r *http.Request) { r.Host = "evil.example:7070" }, 403},
	} {
		if code, body := send(t, "POST", s.URL+"/api/services", web, c.edit); code != c.want {
			t.Errorf("%s: %d %s", name, code, body)
		}
	}
}

func TestInputErrors(t *testing.T) {
	s := setup(t)
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"POST", "/api/services", `{"name":"web"`, 400},
		{"POST", "/api/services", `{"name":"../x","version":"v1","command":["a"]}`, 400},
		{"POST", "/api/services", `{"name":"web","version":"v1","replica":3,"command":["a"]}`, 400}, // 오타
		{"POST", "/api/services", `{"name":"web","version":"v1","replicas":1000,"command":["a"]}`, 400},
		{"POST", "/api/services/none/scale", `{"replicas":1}`, 404},
		{"POST", "/api/services/none/scale", `{}`, 400},
		{"POST", "/api/instances/none/kill", ``, 404},
		{"DELETE", "/api/services/none", ``, 404},
	} {
		if code, body := send(t, c.method, s.URL+c.path, c.body, nil); code != c.want || !strings.Contains(body, "error") {
			t.Errorf("%s %s %s: %d %s", c.method, c.path, c.body, code, body)
		}
	}
}

func TestMetricsAndPage(t *testing.T) {
	s := setup(t)
	send(t, "POST", s.URL+"/api/services", web, nil)
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		_, m := send(t, "GET", s.URL+"/metrics", "", nil)
		if strings.Contains(m, `dure_instances{service="web",phase="ready"} 2`) {
			if !strings.Contains(m, `dure_request_duration_seconds_bucket{service="web",le="+Inf"} 0`) {
				t.Errorf("히스토그램 없음:\n%s", m)
			}
			break
		}
		if time.Now().After(end) {
			t.Fatalf("시간 초과:\n%s", m)
		}
	}
	if code, page := send(t, "GET", s.URL+"/", "", nil); code != 200 || !strings.Contains(page, "<title>두레") {
		t.Errorf("화면: %d", code)
	}
}
