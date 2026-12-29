package runtime

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/ci667702-star/Dure/internal/core"
)

// Process는 인스턴스를 운영체제 프로세스로 띄운다.
type Process struct {
	mu    sync.Mutex
	ports map[int]bool // 지금 나눠 준 포트. 두 인스턴스에 같은 포트를 주지 않기 위함
}

func NewProcess() *Process { return &Process{ports: map[int]bool{}} }

func (p *Process) Start(spec core.Spec, id string) (Handle, error) {
	port, err := p.takePort()
	if err != nil {
		return nil, err
	}
	args := make([]string, len(spec.Command))
	for i, a := range spec.Command {
		if a == "{self}" { // 두레 실행 파일 자신 (내장 예제 앱용)
			if a, err = os.Executable(); err != nil {
				p.freePort(port)
				return nil, err
			}
		}
		args[i] = strings.ReplaceAll(a, "{port}", fmt.Sprint(port))
	}

	cmd := exec.Command(args[0], args[1:]...)
	cmd.Env = os.Environ()
	for k, v := range spec.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Env = append(cmd.Env, fmt.Sprintf("PORT=%d", port), "VERSION="+spec.Version, "INSTANCE_ID="+id)
	h := &proc{cmd: cmd, addr: fmt.Sprintf("127.0.0.1:%d", port), done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = &h.logs, &h.logs
	cmd.WaitDelay = time.Second // 손자 프로세스가 출력을 붙잡고 있어도 기다림을 끝낸다
	isolate(cmd)
	if err := cmd.Start(); err != nil {
		p.freePort(port)
		return nil, fmt.Errorf("실행 실패: %w", err)
	}
	go func() {
		h.err = cmd.Wait()
		p.freePort(port)
		close(h.done)
	}()
	return h, nil
}

// takePort는 운영체제에 빈 포트를 물어본다. 포트를 닫고 앱이 다시 여는 짧은 틈에
// 다른 프로그램이 가로챌 수는 있다. 그러면 앱이 시작에 실패하고, 엔진이 새 포트로 다시 띄운다.
func (p *Process) takePort() (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for range 50 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return 0, err
		}
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		if !p.ports[port] {
			p.ports[port] = true
			return port, nil
		}
	}
	return 0, fmt.Errorf("빈 포트를 찾지 못함")
}

func (p *Process) freePort(port int) {
	p.mu.Lock()
	delete(p.ports, port)
	p.mu.Unlock()
}

type proc struct {
	cmd  *exec.Cmd
	addr string
	done chan struct{}
	err  error
	logs ring
}

func (h *proc) Addr() string          { return h.addr }
func (h *proc) PID() int              { return h.cmd.Process.Pid }
func (h *proc) Done() <-chan struct{} { return h.done }
func (h *proc) Logs() []string        { return h.logs.lines() }
func (h *proc) Err() error {
	select {
	case <-h.done:
		return h.err
	default:
		return nil
	}
}

func (h *proc) alive() bool {
	select {
	case <-h.done:
		return false
	default:
		return true
	}
}

func (h *proc) Terminate() {
	if h.alive() {
		terminate(h.cmd)
	}
}

func (h *proc) Kill() {
	if h.alive() {
		kill(h.cmd)
	}
}

func (h *proc) Pause() {
	if h.alive() {
		pause(h.cmd)
	}
}

// ring은 최근 출력만 기억하는 Writer다. 로그가 많은 앱이 메모리를 다 쓰지 못하게 한다.
type ring struct {
	mu  sync.Mutex
	buf []byte
}

const ringMax = 8 << 10

func (r *ring) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf = append(r.buf, p...)
	if over := len(r.buf) - ringMax; over > 0 {
		r.buf = append(r.buf[:0], r.buf[over:]...)
	}
	return len(p), nil
}

func (r *ring) lines() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := string(bytes.TrimSpace(r.buf))
	if s == "" {
		return nil
	}
	l := strings.Split(strings.ToValidUTF8(s, "?"), "\n")
	return l[max(0, len(l)-50):]
}
