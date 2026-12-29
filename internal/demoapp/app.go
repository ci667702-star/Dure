// Package demoapp은 두레가 관리할 예제 웹 서버다. 환경 변수 FAULT로 일부러 고장 낼 수 있다.
package demoapp

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

// Run은 종료 신호를 받을 때까지 서버를 돌린다.
//
//	FAULT=crash   시작하자마자 죽는다
//	FAULT=hang    떠 있지만 헬스체크에 실패한다
//	FAULT=errors  헬스체크는 통과하지만 요청의 40%가 500을 낸다
//	FAULT=stubborn 종료 신호를 무시한다
func Run() error {
	fault, version, id := os.Getenv("FAULT"), os.Getenv("VERSION"), os.Getenv("INSTANCE_ID")
	if fault == "crash" {
		return fmt.Errorf("설정 오류: DB_URL이 없습니다 (일부러 낸 고장)")
	}
	work, _ := strconv.Atoi(os.Getenv("WORK_MS"))
	if work <= 0 {
		work = 20
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if fault == "hang" {
			http.Error(w, "아직 준비 안 됨", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		ms := work/2 + rand.IntN(work)
		if v, err := strconv.Atoi(r.URL.Query().Get("ms")); err == nil && v >= 0 && v <= 30000 {
			ms = v
		}
		time.Sleep(time.Duration(ms) * time.Millisecond)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if fault == "errors" && rand.Float64() < 0.4 {
			w.WriteHeader(http.StatusInternalServerError)
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"instance": id, "version": version})
	})

	srv := &http.Server{Addr: "127.0.0.1:" + os.Getenv("PORT"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, os.Interrupt)
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	fmt.Printf("%s %s 시작, 포트 %s\n", id, version, os.Getenv("PORT"))
	for {
		select {
		case err := <-errc:
			return err
		case <-stop:
			if fault == "stubborn" {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return srv.Shutdown(ctx)
		}
	}
}
