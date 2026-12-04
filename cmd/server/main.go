package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"taskflow/internal/server"
	"taskflow/internal/service"
	"taskflow/internal/storage"
)

func main() {
	if err := run(); err != nil {
		log.Printf("error: %v", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	workers := flag.Int("workers", service.DefaultWorkers, "number of workers (at least 2)")
	queueSize := flag.Int("queue", service.DefaultQueueSize, "queue capacity")
	taskTimeout := flag.Duration("task-timeout", service.DefaultTaskTimeout, "time limit for analysing one task")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "time limit for graceful shutdown")
	delay := flag.Duration("delay", 0, "demo only: wait this long before analysing each task")
	flag.Parse()

	var proc service.Processor = service.DescriptionAnalyzer{}
	if *delay > 0 {
		proc = service.DelayedProcessor{Next: proc, Delay: *delay}
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	svc, err := service.New(storage.NewMemoryStore(), service.SystemClock{}, proc, service.Config{
		Workers:     *workers,
		QueueSize:   *queueSize,
		TaskTimeout: *taskTimeout,
	})
	if err != nil {
		return errors.Join(err, ln.Close())
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, func() {
		log.Printf("shutdown started: new tasks are rejected, waiting up to %s for accepted tasks", *shutdownTimeout)
	})

	log.Printf("TaskFlow API listening on %s (workers: %d, queue: %d, task timeout: %s)", ln.Addr(), *workers, *queueSize, *taskTimeout)
	if err := server.Run(ctx, ln, svc, *shutdownTimeout); err != nil {
		return err
	}
	log.Print("stopped: all accepted tasks finished, workers exited")
	return nil
}
