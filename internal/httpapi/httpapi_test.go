package httpapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"taskflow/internal/httpapi"
	"taskflow/internal/service"
	"taskflow/internal/storage"
	"taskflow/internal/task"
)

const timeout = 2 * time.Second

type gateProcessor struct {
	started chan task.ID
	release chan struct{}
	once    sync.Once
}

func newGate() *gateProcessor {
	return &gateProcessor{started: make(chan task.ID, 100), release: make(chan struct{})}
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

func (p *gateProcessor) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-p.started:
	case <-time.After(timeout):
		t.Fatal("timed out waiting for a worker")
	}
}

type env struct {
	svc     *service.Service
	handler http.Handler
}

func newEnv(t *testing.T, proc service.Processor, cfg service.Config) *env {
	t.Helper()
	if cfg.Workers == 0 {
		cfg = service.Config{Workers: 2, QueueSize: 10, TaskTimeout: time.Minute}
	}
	svc, err := service.New(storage.NewMemoryStore(), nil, proc, cfg)
	if err != nil {
		t.Fatalf("service.New: %v", err)
	}
	t.Cleanup(func() { _ = svc.Shutdown(context.Background()) })
	return &env{svc: svc, handler: httpapi.New(svc)}
}

func (e *env) shutdown(t *testing.T) {
	t.Helper()
	if err := e.svc.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func (e *env) do(t *testing.T, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json (body %q)", ct, rec.Body.String())
	}
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("response is not valid JSON: %v\n%s", err, rec.Body.String())
	}
	return v
}

func expectStatus(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, want, rec.Body.String())
	}
}

func TestCreateTask_Accepted(t *testing.T) {
	e := newEnv(t, nil, service.Config{})

	rec := e.do(t, http.MethodPost, "/tasks", `{"title":"Сдать CP3","description":"Hello Go world","priority":"high","tags":["Go","#study"]}`)

	expectStatus(t, rec, http.StatusAccepted)
	got := decode[httpapi.TaskResponse](t, rec)
	if got.ID != 1 || got.Status != "queued" || got.Priority != "high" || got.Title != "Сдать CP3" {
		t.Fatalf("response = %+v", got)
	}
	if !slices.Equal(got.Tags, []string{"go", "study"}) {
		t.Errorf("Tags = %v", got.Tags)
	}
	if got.Result != nil {
		t.Errorf("a just-queued task must not have a result yet: %+v", got.Result)
	}
	if loc := rec.Header().Get("Location"); loc != "/tasks/1" {
		t.Errorf("Location = %q, want /tasks/1", loc)
	}
}

func TestCreateTask_InvalidRequests(t *testing.T) {
	tests := []struct {
		name     string
		body     string
		status   int
		errorHas string
	}{
		{"empty body", "", http.StatusBadRequest, "request body is empty"},
		{"malformed JSON", `{"title":`, http.StatusBadRequest, "invalid JSON"},
		{"not an object", `[1, 2]`, http.StatusBadRequest, "invalid JSON"},
		{"wrong field type", `{"title": 5}`, http.StatusBadRequest, "invalid JSON"},
		{"unknown field", `{"title":"x","owner":"me"}`, http.StatusBadRequest, `unknown field "owner"`},
		{"two objects", `{"title":"a"} {"title":"b"}`, http.StatusBadRequest, "single JSON object"},
		{"bad deadline format", `{"title":"x","deadline":"tomorrow"}`, http.StatusBadRequest, "invalid JSON"},
		{"too large", `{"title":"` + strings.Repeat("a", httpapi.MaxBodyBytes) + `"}`, http.StatusRequestEntityTooLarge, "at most"},
		{"empty title", `{"title":"   "}`, http.StatusUnprocessableEntity, "title must not be empty"},
		{"unknown priority", `{"title":"x","priority":"urgent"}`, http.StatusUnprocessableEntity, "priority"},
		{"deadline in the past", `{"title":"x","deadline":"2020-01-01T00:00:00Z"}`, http.StatusUnprocessableEntity, "deadline must not be in the past"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, nil, service.Config{})

			rec := e.do(t, http.MethodPost, "/tasks", tt.body)

			expectStatus(t, rec, tt.status)
			got := decode[httpapi.ErrorResponse](t, rec)
			if !strings.Contains(got.Error, tt.errorHas) {
				t.Errorf("error = %q, want it to contain %q", got.Error, tt.errorHas)
			}
			list := decode[[]httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks", ""))
			if len(list) != 0 {
				t.Errorf("invalid request created tasks: %+v", list)
			}
		})
	}
}

func TestGetTask_ReturnsResultAfterProcessing(t *testing.T) {
	e := newEnv(t, nil, service.Config{})
	expectStatus(t, e.do(t, http.MethodPost, "/tasks", `{"title":"a","description":"Тесты, тесты и ещё раз тесты! Пул воркеров."}`), http.StatusAccepted)
	expectStatus(t, e.do(t, http.MethodPost, "/tasks", `{"title":"b"}`), http.StatusAccepted)
	e.shutdown(t)

	rec := e.do(t, http.MethodGet, "/tasks/1", "")
	expectStatus(t, rec, http.StatusOK)
	done := decode[httpapi.TaskResponse](t, rec)
	if done.Status != "done" || done.Result == nil {
		t.Fatalf("task 1 = %+v, want done with a result", done)
	}
	want := httpapi.ResultResponse{Words: 8, Characters: 43, UniqueWords: 6, Keywords: []string{"тесты", "воркеров"}}
	if done.Result.Words != want.Words || done.Result.Characters != want.Characters ||
		done.Result.UniqueWords != want.UniqueWords || !slices.Equal(done.Result.Keywords, want.Keywords) {
		t.Errorf("result = %+v, want %+v", *done.Result, want)
	}
	if done.Worker < 1 || done.Worker > 2 || done.Error != "" {
		t.Errorf("worker = %d, error = %q", done.Worker, done.Error)
	}

	failed := decode[httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks/2", ""))
	if failed.Status != "failed" || failed.Result != nil || failed.Error != task.ErrNothingToAnalyze.Error() {
		t.Errorf("task 2 = %+v, want failed with the reason and no result", failed)
	}
}

func TestGetTask_NotFoundAndBadID(t *testing.T) {
	e := newEnv(t, nil, service.Config{})

	rec := e.do(t, http.MethodGet, "/tasks/42", "")
	expectStatus(t, rec, http.StatusNotFound)
	if got := decode[httpapi.ErrorResponse](t, rec); got.Error != "task 42 not found" {
		t.Errorf("error = %q", got.Error)
	}

	for _, id := range []string{"abc", "0", "-1"} {
		rec := e.do(t, http.MethodGet, "/tasks/"+id, "")
		expectStatus(t, rec, http.StatusBadRequest)
		if got := decode[httpapi.ErrorResponse](t, rec); !strings.Contains(got.Error, "positive integer") {
			t.Errorf("id %q: error = %q", id, got.Error)
		}
	}
}

func TestRoutingAndMethods(t *testing.T) {
	e := newEnv(t, nil, service.Config{})

	rec := e.do(t, http.MethodDelete, "/tasks/1", "")
	expectStatus(t, rec, http.StatusMethodNotAllowed)
	if allow := rec.Header().Get("Allow"); !strings.Contains(allow, "GET") {
		t.Errorf("Allow = %q", allow)
	}
	expectStatus(t, e.do(t, http.MethodGet, "/nope", ""), http.StatusNotFound)

	rec = e.do(t, http.MethodGet, "/tasks?status=blocked", "")
	expectStatus(t, rec, http.StatusBadRequest)
}

func TestListAndStats(t *testing.T) {
	e := newEnv(t, nil, service.Config{Workers: 3, QueueSize: 7, TaskTimeout: time.Minute})
	expectStatus(t, e.do(t, http.MethodPost, "/tasks", `{"title":"a","description":"текст"}`), http.StatusAccepted)
	expectStatus(t, e.do(t, http.MethodPost, "/tasks", `{"title":"b"}`), http.StatusAccepted)
	e.shutdown(t)

	done := decode[[]httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks?status=done", ""))
	if len(done) != 1 || done[0].ID != 1 {
		t.Errorf("GET /tasks?status=done = %+v", done)
	}

	rec := e.do(t, http.MethodGet, "/stats", "")
	expectStatus(t, rec, http.StatusOK)
	stats := decode[httpapi.StatsResponse](t, rec)
	if stats.Statuses["done"] != 1 || stats.Statuses["failed"] != 1 || stats.Workers != 3 || stats.Capacity != 7 {
		t.Errorf("stats = %+v", stats)
	}
}

func TestCreateTask_DoesNotWaitForProcessing(t *testing.T) {
	proc := newGate()
	e := newEnv(t, proc, service.Config{})
	t.Cleanup(proc.open)

	responded := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"title":"x","description":"Hello Go world"}`))
		rec := httptest.NewRecorder()
		e.handler.ServeHTTP(rec, req)
		responded <- rec
	}()
	var rec *httptest.ResponseRecorder
	select {
	case rec = <-responded:
	case <-time.After(timeout):
		t.Fatal("POST /tasks waited for processing instead of answering at once")
	}
	expectStatus(t, rec, http.StatusAccepted)
	proc.waitStarted(t)

	running := decode[httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks/1", ""))
	if running.Status != "in_progress" || running.Result != nil {
		t.Fatalf("while the worker is busy: %+v, want in_progress without a result", running)
	}

	proc.open()
	e.shutdown(t)

	done := decode[httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks/1", ""))
	if done.Status != "done" || done.Result == nil || done.Result.Words != 3 {
		t.Fatalf("after processing: %+v", done)
	}
}

func TestConcurrentRequests(t *testing.T) {
	e := newEnv(t, nil, service.Config{Workers: 4, QueueSize: 100, TaskTimeout: time.Minute})
	srv := httptest.NewServer(e.handler)
	t.Cleanup(srv.Close)

	const clients = 40
	ids := make(chan task.ID, clients)
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			body := fmt.Sprintf(`{"title":"t%d","description":"%s"}`, c, strings.Repeat("слово ", c+1))
			resp, err := http.Post(srv.URL+"/tasks", "application/json", strings.NewReader(body))
			if err != nil {
				t.Errorf("POST: %v", err)
				return
			}
			defer resp.Body.Close()
			var got httpapi.TaskResponse
			if resp.StatusCode != http.StatusAccepted || json.NewDecoder(resp.Body).Decode(&got) != nil {
				t.Errorf("POST: status %d", resp.StatusCode)
				return
			}
			ids <- got.ID
		}()
		go func() {
			defer wg.Done()
			resp, err := http.Get(srv.URL + "/tasks")
			if err != nil {
				t.Errorf("GET: %v", err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET /tasks: status %d", resp.StatusCode)
			}
		}()
	}
	wg.Wait()
	close(ids)
	e.shutdown(t)

	seen := make(map[task.ID]bool)
	for id := range ids {
		if seen[id] {
			t.Fatalf("id %d returned twice", id)
		}
		seen[id] = true
	}
	if len(seen) != clients {
		t.Fatalf("got %d ids, want %d", len(seen), clients)
	}
	list := decode[[]httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks?status=done", ""))
	if len(list) != clients {
		t.Fatalf("done tasks = %d, want %d", len(list), clients)
	}
	for _, tk := range list {
		var n int
		if _, err := fmt.Sscanf(tk.Title, "t%d", &n); err != nil {
			t.Fatalf("unexpected title %q", tk.Title)
		}
		if tk.Result == nil || tk.Result.Words != n+1 {
			t.Errorf("task %d (%s): result %+v, want %d words", tk.ID, tk.Title, tk.Result, n+1)
		}
	}
}

func TestCreateTask_QueueFull(t *testing.T) {
	proc := newGate()
	e := newEnv(t, proc, service.Config{Workers: 2, QueueSize: 1, TaskTimeout: time.Minute})
	t.Cleanup(proc.open)
	body := `{"title":"x","description":"текст"}`

	expectStatus(t, e.do(t, http.MethodPost, "/tasks", body), http.StatusAccepted)
	proc.waitStarted(t)
	expectStatus(t, e.do(t, http.MethodPost, "/tasks", body), http.StatusAccepted)
	proc.waitStarted(t)
	expectStatus(t, e.do(t, http.MethodPost, "/tasks", body), http.StatusAccepted)

	rec := e.do(t, http.MethodPost, "/tasks", body)

	expectStatus(t, rec, http.StatusServiceUnavailable)
	if rec.Header().Get("Retry-After") == "" {
		t.Error("Retry-After header is missing")
	}
	if got := decode[httpapi.ErrorResponse](t, rec); got.Error != "task queue is full, try again later" {
		t.Errorf("error = %q", got.Error)
	}
	list := decode[[]httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks", ""))
	if len(list) != 3 {
		t.Fatalf("tasks after a rejected request = %d, want 3", len(list))
	}
	proc.open()
}

func TestRequestContextDoesNotCancelAcceptedTask(t *testing.T) {
	proc := newGate()
	e := newEnv(t, proc, service.Config{})
	t.Cleanup(proc.open)

	ctx, cancelRequest := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"title":"x","description":"Hello Go world"}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	expectStatus(t, rec, http.StatusAccepted)
	proc.waitStarted(t)

	cancelRequest()
	proc.open()
	e.shutdown(t)

	got := decode[httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks/1", ""))
	if got.Status != "done" {
		t.Fatalf("status = %s (%s), want done: the request context must not cancel processing", got.Status, got.Error)
	}
}

func TestCanceledRequestCreatesNoTask(t *testing.T) {
	e := newEnv(t, nil, service.Config{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"title":"x"}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)

	expectStatus(t, rec, http.StatusServiceUnavailable)
	if list := decode[[]httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks", "")); len(list) != 0 {
		t.Fatalf("canceled request created %d tasks", len(list))
	}
}

func TestTimedOutTaskIsReportedAsFailed(t *testing.T) {
	proc := newGate()
	e := newEnv(t, proc, service.Config{Workers: 2, QueueSize: 5, TaskTimeout: 20 * time.Millisecond})
	t.Cleanup(proc.open)

	expectStatus(t, e.do(t, http.MethodPost, "/tasks", `{"title":"x","description":"текст"}`), http.StatusAccepted)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := e.svc.Shutdown(ctx); err != nil {
		t.Fatalf("the task timeout did not stop processing: %v", err)
	}

	got := decode[httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks/1", ""))
	if got.Status != "failed" || got.Error != "processing timed out after 20ms" || got.Result != nil {
		t.Fatalf("task = %+v, want failed by timeout without a result", got)
	}
}

func TestSubmissionsRejectedAfterShutdownBegins(t *testing.T) {
	proc := newGate()
	e := newEnv(t, proc, service.Config{})
	t.Cleanup(proc.open)
	expectStatus(t, e.do(t, http.MethodPost, "/tasks", `{"title":"running","description":"текст"}`), http.StatusAccepted)
	proc.waitStarted(t)

	e.svc.StopAccepting()

	rec := e.do(t, http.MethodPost, "/tasks", `{"title":"late","description":"текст"}`)
	expectStatus(t, rec, http.StatusServiceUnavailable)
	if got := decode[httpapi.ErrorResponse](t, rec); !strings.Contains(got.Error, "shutting down") {
		t.Errorf("error = %q", got.Error)
	}
	running := decode[httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks/1", ""))
	if running.Status != "in_progress" {
		t.Errorf("reads must keep working during shutdown: %+v", running)
	}

	proc.open()
	e.shutdown(t)
	if got := decode[httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks/1", "")); got.Status != "done" {
		t.Fatalf("accepted task after shutdown: %s, want done", got.Status)
	}
	if list := decode[[]httpapi.TaskResponse](t, e.do(t, http.MethodGet, "/tasks", "")); len(list) != 1 {
		t.Fatalf("tasks = %d, want 1: the rejected request must not create a task", len(list))
	}
}
