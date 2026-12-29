// 두레(Dure)는 서버 프로그램을 여러 개 띄워 두고 죽으면 살리고, 끊김 없이 교체하는 작은 오케스트레이터다.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/ci667702-star/Dure/internal/api"
	"github.com/ci667702-star/Dure/internal/core"
	"github.com/ci667702-star/Dure/internal/demoapp"
	"github.com/ci667702-star/Dure/internal/engine"
	"github.com/ci667702-star/Dure/internal/loadgen"
	"github.com/ci667702-star/Dure/internal/runtime"
	"github.com/ci667702-star/Dure/internal/scenario"
)

const usage = `두레 - 서버를 띄우고, 죽으면 살리고, 끊김 없이 배포합니다.

바로 해보기
  dure demo                      예제 서비스와 부하를 띄우고 관제 화면을 연다

운영
  dure server                    두레를 시작한다
  dure apply <파일.json>         서비스를 선언하거나 바꾼다
  dure status                    현재 상태
  dure scale <서비스> <대수>
  dure deploy <서비스> <버전> [키=값...]
  dure rollback <서비스>         진행 중인 배포를 되돌린다
  dure delete <서비스>
  dure logs <인스턴스>

고장 내기
  dure kill <인스턴스>           kill -9
  dure pause <인스턴스>          멈춤 (응답 없음)

측정
  dure bench [-trials 20] [-o 결과.json]
  dure record [-o 기록.json]

CLI가 접속할 주소는 환경 변수 DURE_API로 바꾼다 (기본 http://127.0.0.1:7070)
`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "오류:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		fmt.Print(usage)
		return nil
	}
	cmd, args := args[0], args[1:]
	need := func(n int) error {
		if len(args) < n {
			return errors.New("인자가 부족합니다. 사용법은 dure help")
		}
		return nil
	}
	switch cmd {
	case "app": // 내장 예제 앱. 사용자가 직접 부를 일은 없다
		return demoapp.Run()
	case "server", "demo":
		return serve(cmd == "demo", args)
	case "bench", "record":
		return measure(cmd, args)
	case "status":
		return status()
	case "apply":
		if err := need(1); err != nil {
			return err
		}
		b, err := os.ReadFile(args[0])
		if err != nil {
			return err
		}
		return call("POST", "/api/services", json.RawMessage(b), nil)
	case "scale":
		if err := need(2); err != nil {
			return err
		}
		n, err := strconv.Atoi(args[1])
		if err != nil {
			return fmt.Errorf("대수는 숫자여야 합니다: %q", args[1])
		}
		return call("POST", "/api/services/"+args[0]+"/scale", map[string]int{"replicas": n}, nil)
	case "deploy":
		if err := need(2); err != nil {
			return err
		}
		env := map[string]string{}
		for _, kv := range args[2:] {
			k, v, ok := cut(kv)
			if !ok {
				return fmt.Errorf("환경 변수는 키=값 형태여야 합니다: %q", kv)
			}
			env[k] = v
		}
		return call("POST", "/api/services/"+args[0]+"/deploy", map[string]any{"version": args[1], "env": env}, nil)
	case "rollback":
		if err := need(1); err != nil {
			return err
		}
		return call("POST", "/api/services/"+args[0]+"/rollback", nil, nil)
	case "delete":
		if err := need(1); err != nil {
			return err
		}
		return call("DELETE", "/api/services/"+args[0], nil, nil)
	case "kill", "pause":
		if err := need(1); err != nil {
			return err
		}
		return call("POST", "/api/instances/"+args[0]+"/"+cmd, nil, nil)
	case "logs":
		if err := need(1); err != nil {
			return err
		}
		var out struct{ Lines []string }
		if err := call("GET", "/api/instances/"+args[0]+"/logs", nil, &out); err != nil {
			return err
		}
		for _, l := range out.Lines {
			fmt.Println(l)
		}
		return nil
	case "help", "-h", "--help":
		fmt.Print(usage)
		return nil
	}
	return fmt.Errorf("모르는 명령입니다: %s. 사용법은 dure help", cmd)
}

func cut(s string) (k, v string, ok bool) {
	for i := range s {
		if s[i] == '=' {
			return s[:i], s[i+1:], i > 0
		}
	}
	return
}

func serve(demo bool, args []string) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	apiAddr := fs.String("api", "127.0.0.1:7070", "관제 화면과 API 주소. 프로그램을 실행할 수 있는 API이므로 외부에 열지 말 것")
	proxyAddr := fs.String("proxy", "127.0.0.1:7080", "서비스 요청을 받는 주소")
	state := fs.String("state", ".dure/state.json", "상태 파일")
	rps := fs.Int("rps", 50, "demo에서 보낼 초당 요청 수")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var store engine.Store = engine.File(*state)
	if demo {
		store = engine.Memory{}
	}
	// 주소를 먼저 잡는다. 이미 다른 두레가 떠 있다면 같은 상태 파일을 건드리기 전에 멈춘다.
	al, err := net.Listen("tcp", *apiAddr)
	if err != nil {
		return err
	}
	defer al.Close()
	pl, err := net.Listen("tcp", *proxyAddr)
	if err != nil {
		return err
	}
	defer pl.Close()
	e, err := engine.New(runtime.NewProcess(), store)
	if err != nil {
		return err
	}
	apiSrv := &http.Server{Handler: api.Handler(e, demo), ReadHeaderTimeout: 5 * time.Second}
	proxySrv := &http.Server{Handler: e.Proxy, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 2)
	go func() { errc <- apiSrv.Serve(al) }()
	go func() { errc <- proxySrv.Serve(pl) }()
	fmt.Printf("관제 화면  http://%s\n서비스     http://%s/s/<서비스>/\n", al.Addr(), pl.Addr())

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if demo {
		if err := e.Apply(scenario.DemoSpec(4)); err != nil {
			e.Close()
			return err
		}
		// 첫 인스턴스가 준비된 뒤에 부하를 건다. 먼저 걸면 받을 곳이 없어 실패부터 쌓인다.
		for range 100 {
			if v, err := e.View(0); err != nil || v.Services[0].Phase == core.Steady {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		load := loadgen.Start("http://"+pl.Addr().String()+"/s/web/", max(1, *rps))
		defer load.Stop()
	}
	select {
	case err = <-errc:
	case <-ctx.Done():
		fmt.Println("\n남은 요청을 마치고 종료합니다")
	}
	// 엔진이 인스턴스를 비우는 동안 프록시는 계속 떠 있어야 처리 중인 응답이 끝까지 나간다.
	e.Close()
	sctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	_ = proxySrv.Shutdown(sctx)
	_ = apiSrv.Close()
	return err
}

func measure(cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	out := fs.String("o", cmd+".json", "결과 파일")
	trials := fs.Int("trials", 20, "되풀이 횟수")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var v any
	var err error
	if cmd == "bench" {
		if *trials < 1 {
			return errors.New("trials는 1 이상이어야 합니다")
		}
		v, err = scenario.Bench(os.Stdout, *trials)
	} else {
		v, err = scenario.Record(os.Stdout)
	}
	if err != nil {
		return err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(*out, b, 0o644)
}

func call(method, path string, in, out any) error {
	base := os.Getenv("DURE_API")
	if base == "" {
		base = "http://127.0.0.1:7070"
	}
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("JSON이 올바르지 않습니다: %w", err)
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, base+path, body)
	if err != nil {
		return err
	}
	res, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return fmt.Errorf("두레에 연결할 수 없습니다. dure server가 떠 있는지 확인하세요 (%w)", err)
	}
	defer res.Body.Close()
	if res.StatusCode >= 400 {
		var e struct{ Error string }
		_ = json.NewDecoder(res.Body).Decode(&e)
		return fmt.Errorf("%s (%d)", e.Error, res.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(res.Body).Decode(out)
	}
	fmt.Println("완료")
	return nil
}

func status() error {
	var v engine.View
	if err := call("GET", "/api/state", nil, &v); err != nil {
		return err
	}
	if len(v.Services) == 0 {
		fmt.Println("등록된 서비스가 없습니다")
	}
	for _, s := range v.Services {
		fmt.Printf("%s  %s  목표 %d대  상태 %s  %.0f req/s  오류 %.1f%%  p95 %.0fms\n", s.Name, s.Version, s.Replicas, s.Phase, s.RPS, 100*s.ErrRate, s.P95)
		for _, i := range s.Instances {
			fmt.Printf("  %-18s %-8s %-9s pid %-7d %s  요청 %d\n", i.ID, i.Version, i.Phase, i.PID, i.Addr, i.Total)
		}
		if s.Reason != "" {
			fmt.Printf("  마지막 되돌리기 이유: %s\n", s.Reason)
		}
	}
	return nil
}
