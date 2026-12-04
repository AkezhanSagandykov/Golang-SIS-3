package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"taskflow/internal/service"
	"taskflow/internal/task"
	"taskflow/internal/worker"
)

const MaxBodyBytes = 1 << 20

type API struct {
	svc *service.Service
}

func New(svc *service.Service) http.Handler {
	a := &API{svc: svc}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", a.createTask)
	mux.HandleFunc("GET /tasks", a.listTasks)
	mux.HandleFunc("GET /tasks/{id}", a.getTask)
	mux.HandleFunc("GET /stats", a.stats)
	return mux
}

type CreateTaskRequest struct {
	Title       string     `json:"title"`
	Description string     `json:"description"`
	Priority    string     `json:"priority"`
	Tags        []string   `json:"tags"`
	Deadline    *time.Time `json:"deadline"`
}

type ResultResponse struct {
	Words       int      `json:"words"`
	Characters  int      `json:"characters"`
	UniqueWords int      `json:"unique_words"`
	Keywords    []string `json:"keywords"`
}

type TaskResponse struct {
	ID          task.ID         `json:"id"`
	Title       string          `json:"title"`
	Description string          `json:"description,omitempty"`
	Status      string          `json:"status"`
	Priority    string          `json:"priority"`
	Tags        []string        `json:"tags,omitempty"`
	Deadline    *time.Time      `json:"deadline,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	Worker      int             `json:"worker,omitempty"`
	Result      *ResultResponse `json:"result,omitempty"`
	Error       string          `json:"error,omitempty"`
}

type StatsResponse struct {
	Statuses map[string]int `json:"statuses"`
	Queued   int            `json:"queued"`
	Capacity int            `json:"capacity"`
	Workers  int            `json:"workers"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

func (a *API) createTask(w http.ResponseWriter, r *http.Request) {
	var req CreateTaskRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	params, err := req.params()
	if err != nil {
		writeError(w, err)
		return
	}

	t, err := a.svc.CreateAndSubmit(r.Context(), params)
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Location", fmt.Sprintf("/tasks/%d", t.ID))
	writeJSON(w, http.StatusAccepted, toResponse(t))
}

func (a *API) getTask(w http.ResponseWriter, r *http.Request) {
	n, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || n <= 0 {
		writeError(w, badRequest("task id must be a positive integer, got %q", r.PathValue("id")))
		return
	}

	t, err := a.svc.Get(task.ID(n))
	if errors.Is(err, task.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, ErrorResponse{Error: fmt.Sprintf("task %d not found", n)})
		return
	}
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toResponse(t))
}

func (a *API) listTasks(w http.ResponseWriter, r *http.Request) {
	var f service.Filter
	if s := r.URL.Query().Get("status"); s != "" {
		status, err := task.ParseStatus(s)
		if err != nil {
			writeError(w, badRequest("unknown status %q", s))
			return
		}
		f.Status = status
	}

	tasks, err := a.svc.List(f)
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]TaskResponse, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, toResponse(t))
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *API) stats(w http.ResponseWriter, r *http.Request) {
	counts, err := a.svc.Stats()
	if err != nil {
		writeError(w, err)
		return
	}
	resp := StatsResponse{Statuses: make(map[string]int, len(counts))}
	for status, n := range counts {
		resp.Statuses[status.String()] = n
	}
	q := a.svc.Queue()
	resp.Queued, resp.Capacity, resp.Workers = q.Queued, q.Capacity, q.Workers
	writeJSON(w, http.StatusOK, resp)
}

func (req CreateTaskRequest) params() (task.Params, error) {
	p := task.Params{
		Title:       req.Title,
		Description: req.Description,
		Tags:        req.Tags,
	}
	if req.Priority != "" {
		priority, err := task.ParsePriority(req.Priority)
		if err != nil {
			return task.Params{}, err
		}
		p.Priority = priority
	}
	if req.Deadline != nil {
		p.Deadline = *req.Deadline
	}
	return p, nil
}

func toResponse(t task.Task) TaskResponse {
	resp := TaskResponse{
		ID:          t.ID,
		Title:       t.Title,
		Description: t.Description,
		Status:      t.Status().String(),
		Priority:    t.Priority.String(),
		Tags:        t.Tags,
		CreatedAt:   t.CreatedAt,
		UpdatedAt:   t.UpdatedAt,
		Worker:      t.Worker,
	}
	if !t.Deadline.IsZero() {
		deadline := t.Deadline
		resp.Deadline = &deadline
	}
	switch t.Status() {
	case task.StatusDone:
		resp.Result = &ResultResponse{
			Words:       t.Result.Words,
			Characters:  t.Result.Characters,
			UniqueWords: t.Result.UniqueWords,
			Keywords:    t.Result.Keywords,
		}
	case task.StatusFailed:
		resp.Error = t.FailReason
	}
	return resp
}

type requestError struct {
	status int
	msg    string
}

func (e *requestError) Error() string { return e.msg }

func badRequest(format string, args ...any) error {
	return &requestError{status: http.StatusBadRequest, msg: fmt.Sprintf(format, args...)}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var tooLarge *http.MaxBytesError
		switch {
		case errors.As(err, &tooLarge):
			return &requestError{
				status: http.StatusRequestEntityTooLarge,
				msg:    fmt.Sprintf("request body must be at most %d bytes", tooLarge.Limit),
			}
		case errors.Is(err, io.EOF):
			return badRequest("request body is empty, expected a JSON object")
		default:
			return badRequest("invalid JSON: %v", err)
		}
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return badRequest("request body must contain a single JSON object")
	}
	return nil
}

func writeError(w http.ResponseWriter, err error) {
	var reqErr *requestError
	var validationErr *task.ValidationError

	switch {
	case errors.As(err, &reqErr):
		writeJSON(w, reqErr.status, ErrorResponse{Error: reqErr.msg})
	case errors.As(err, &validationErr):
		writeJSON(w, http.StatusUnprocessableEntity, ErrorResponse{Error: validationErr.Error()})
	case errors.Is(err, task.ErrNotFound):
		writeJSON(w, http.StatusNotFound, ErrorResponse{Error: err.Error()})
	case errors.Is(err, worker.ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, ErrorResponse{Error: "task queue is full, try again later"})
	case errors.Is(err, worker.ErrStopped):
		writeJSON(w, http.StatusServiceUnavailable, ErrorResponse{Error: "server is shutting down, new tasks are not accepted"})
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusServiceUnavailable, ErrorResponse{Error: "request canceled"})
	default:
		log.Printf("http: %v", err)
		writeJSON(w, http.StatusInternalServerError, ErrorResponse{Error: "internal server error"})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("http: write response: %v", err)
	}
}
