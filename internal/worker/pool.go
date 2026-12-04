package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"taskflow/internal/task"
)

const MinWorkers = 2

var (
	ErrInvalidConfig   = errors.New("invalid worker pool config")
	ErrQueueFull       = errors.New("queue is full")
	ErrStopped         = errors.New("worker pool is stopped")
	ErrShutdownTimeout = errors.New("shutdown deadline exceeded, unfinished tasks were canceled")
)

type Handler func(ctx context.Context, worker int, id task.ID)

type Pool struct {
	queue   chan task.ID
	handle  Handler
	workers int
	wg      sync.WaitGroup
	cancel  context.CancelFunc

	mu      sync.Mutex
	stopped bool
}

func NewPool(workers, queueSize int, handle Handler) (*Pool, error) {
	if workers < MinWorkers {
		return nil, fmt.Errorf("%w: need at least %d workers, got %d", ErrInvalidConfig, MinWorkers, workers)
	}
	if queueSize < 1 {
		return nil, fmt.Errorf("%w: queue size must be at least 1, got %d", ErrInvalidConfig, queueSize)
	}
	if handle == nil {
		return nil, fmt.Errorf("%w: handler is nil", ErrInvalidConfig)
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		queue:   make(chan task.ID, queueSize),
		handle:  handle,
		workers: workers,
		cancel:  cancel,
	}
	p.wg.Add(workers)
	for i := 1; i <= workers; i++ {
		go p.run(ctx, i)
	}
	return p, nil
}

func (p *Pool) run(ctx context.Context, worker int) {
	defer p.wg.Done()
	for id := range p.queue {
		p.handle(ctx, worker, id)
	}
}

func (p *Pool) Submit(id task.ID) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.stopped {
		return ErrStopped
	}
	select {
	case p.queue <- id:
		return nil
	default:
		return ErrQueueFull
	}
}

func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.stopped {
		p.stopped = true
		close(p.queue)
	}
}

func (p *Pool) Stop(ctx context.Context) error {
	p.Close()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.cancel()
		return nil
	case <-ctx.Done():
		p.cancel()
		<-done
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}

func (p *Pool) Workers() int {
	return p.workers
}

func (p *Pool) Capacity() int {
	return cap(p.queue)
}

func (p *Pool) Queued() int {
	return len(p.queue)
}
