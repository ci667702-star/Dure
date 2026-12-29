// Package health는 인스턴스가 살아서 응답하는지 주기적으로 확인한다.
package health

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
)

// 헬스체크마다 새 연결을 쓴다. 예전 연결이 남아 있어서 통과하는 일을 막는다.
var client = &http.Client{
	Transport:     &http.Transport{DisableKeepAlives: true, Proxy: nil},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

const eager = 25 * time.Millisecond

// Watch는 ctx가 끝날 때까지 확인을 되풀이하고 매번 결과를 report로 알린다.
//
// 처음 성공하기 전까지는 촘촘히 확인한다. 간격대로만 보면 앱이 20ms 만에 떠도
// 다음 확인까지 요청을 못 받아서, 복구 시간이 앱이 아니라 확인 간격으로 정해진다.
func Watch(ctx context.Context, addr string, h core.Health, report func(ok bool)) {
	interval := core.Ms(h.IntervalMs)
	wait := min(eager, interval)
	for {
		ok := check(ctx, "http://"+addr+h.Path, core.Ms(h.TimeoutMs))
		if ctx.Err() != nil {
			return
		}
		report(ok)
		if ok {
			wait = interval
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func check(ctx context.Context, url string, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	res, err := client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4<<10))
	return res.StatusCode >= 200 && res.StatusCode < 300
}
