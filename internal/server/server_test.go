package server_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"taskflow/internal/server"
	"taskflow/internal/service"
	"taskflow/internal/storage"
	"taskflow/internal/task"
	"taskflow/internal/worker"
)

const timeout = 2 * time.Second

type gateProcessor struct {
	started chan task.ID
	release chan struct{}
	once    sync.Once
}

func (p *gateProcessor) Process(ctx context.Context, t task.Task) (task.Result, error) {
	p.started <- t.ID
	select {
	case <-p.release:
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	}
	return task.Analyze(ctx, t.Description)
}

func (p *gateProcessor) open() { p.once.Do(func() { close(p.release) }) }

type running struct {
	svc    *service.Service
	proc   *gateProcessor
	url    string
	addr   string
	stop   context.CancelFunc
	result chan error
}

func start(t *testing.T, shutdownTimeout time.Duration) *running {
	t.Helper()
	proc := &gateProcessor{started: make(chan task.ID, 10), release: make(chan struct{})}
	svc, err := service.New(storage.NewMemoryStore(), nil, proc, service.Config{Workers: 2, QueueSize: 5, TaskTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	r := &running{svc: svc, proc: proc, url: "http://" + ln.Addr().String(), addr: ln.Addr().String(), stop: stop, result: make(chan error, 1)}
	go func() { r.result <- server.Run(ctx, ln, svc, shutdownTimeout) }()
	t.Cleanup(func() {
		proc.open()
		stop()
	})
	return r
}

func (r *running) post(t *testing.T, body string) int {
	t.Helper()
	resp, err := http.Post(r.url+"/tasks", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST /tasks: %v", err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (r *running) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-r.proc.started:
	case <-time.After(timeout):
		t.Fatal("timed out waiting for a worker")
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		runtime.Gosched()
	}
}

func (r *running) acceptsSubmissions() bool {
	_, err := r.svc.CreateAndSubmit(context.Background(), task.Params{Title: "probe"})
	return !errors.Is(err, worker.ErrStopped)
}

func (r *running) acceptsConnections() bool {
	conn, err := net.Dial("tcp", r.addr)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

func TestRun_GracefulShutdownFinishesAcceptedTasks(t *testing.T) {
	r := start(t, 10*time.Second)
	if code := r.post(t, `{"title":"x","description":"Hello Go world"}`); code != http.StatusAccepted {
		t.Fatalf("POST: status %d", code)
	}
	r.waitStarted(t)

	r.stop()

	waitFor(t, "new submissions are rejected", func() bool { return !r.acceptsSubmissions() })
	waitFor(t, "the listener is closed", func() bool { return !r.acceptsConnections() })
	select {
	case err := <-r.result:
		t.Fatalf("Run returned before the accepted task finished: %v", err)
	default:
	}

	r.proc.open()
	select {
	case err := <-r.result:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(timeout):
		t.Fatal("Run did not return after the task finished")
	}

	got, err := r.svc.Get(1)
	if err != nil || got.Status() != task.StatusDone || got.Result.Words != 3 {
		t.Fatalf("accepted task: status %s, result %+v, err %v; want done", got.Status(), got.Result, err)
	}
}

func TestRun_ShutdownTimeoutCancelsUnfinishedTasks(t *testing.T) {
	r := start(t, 50*time.Millisecond)
	if code := r.post(t, `{"title":"x","description":"текст"}`); code != http.StatusAccepted {
		t.Fatalf("POST: status %d", code)
	}
	r.waitStarted(t)

	r.stop()

	var err error
	select {
	case err = <-r.result:
	case <-time.After(timeout):
		t.Fatal("Run did not return after the shutdown timeout")
	}
	if !errors.Is(err, worker.ErrShutdownTimeout) {
		t.Fatalf("Run: err = %v, want ErrShutdownTimeout", err)
	}
	got, _ := r.svc.Get(1)
	if got.Status() != task.StatusFailed || got.FailReason != "processing canceled: shutdown deadline exceeded" {
		t.Fatalf("unfinished task: status %s, reason %q; want failed and canceled", got.Status(), got.FailReason)
	}
	if r.acceptsSubmissions() {
		t.Fatal("service still accepts tasks after Run returned")
	}
}

func TestRun_ServeErrorStillStopsWorkers(t *testing.T) {
	svc, err := service.New(storage.NewMemoryStore(), nil, nil, service.Config{Workers: 2, QueueSize: 1, TaskTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()

	err = server.Run(context.Background(), ln, svc, time.Second)

	if err == nil || !strings.Contains(err.Error(), "serve:") {
		t.Fatalf("Run with a closed listener: err = %v, want a serve error", err)
	}
	if _, err := svc.CreateAndSubmit(context.Background(), task.Params{Title: "x"}); !errors.Is(err, worker.ErrStopped) {
		t.Fatalf("workers still accept tasks after Run failed: %v", err)
	}
}
