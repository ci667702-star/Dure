// Package loadgen은 일정한 속도로 요청을 보내고, 보낸 쪽에서 직접 성공과 실패를 센다.
package loadgen

import (
	"context"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"
)

// Load는 일정한 속도로 요청을 보낸다. 앞 요청이 늦어져도 다음 요청을 미루지 않는다.
// 미루면 서버가 느려진 동안 요청이 줄어들어 문제가 실제보다 작아 보인다.
type Load struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
	s      Sample
}

// Sample은 부하를 보낸 쪽에서 직접 센 결과다.
type Sample struct {
	Sent, Failed int
	Latency      []float64 // ms
}

// Start는 url에 초당 rps건을 보내기 시작한다.
func Start(url string, rps int) *Load {
	ctx, cancel := context.WithCancel(context.Background())
	l := &Load{cancel: cancel}
	client := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 256, Proxy: nil}}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		begin := time.Now()
		for n := 0; ; n++ {
			at := begin.Add(time.Duration(n) * time.Second / time.Duration(rps))
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(at)):
			}
			l.wg.Add(1)
			go func() {
				defer l.wg.Done()
				t := time.Now()
				ok := false
				if res, err := client.Get(url); err == nil {
					_, err = io.Copy(io.Discard, res.Body)
					res.Body.Close()
					ok = err == nil && res.StatusCode < 500
				}
				ms := float64(time.Since(t).Microseconds()) / 1000
				l.mu.Lock()
				l.s.Sent++
				if !ok {
					l.s.Failed++
				}
				l.s.Latency = append(l.s.Latency, ms)
				l.mu.Unlock()
			}()
		}
	}()
	return l
}

// Stop은 보낸 요청이 모두 끝나기를 기다린 뒤 결과를 돌려준다.
func (l *Load) Stop() Sample {
	l.cancel()
	l.wg.Wait()
	return l.s
}

// Percentile은 정렬해 q번째 값을 고른다.
func Percentile(v []float64, q float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := slices.Sorted(slices.Values(v))
	return s[min(len(s)-1, int(q*float64(len(s))))]
}
