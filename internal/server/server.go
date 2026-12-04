package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"taskflow/internal/httpapi"
	"taskflow/internal/service"
)

const readHeaderTimeout = 5 * time.Second

func Run(ctx context.Context, ln net.Listener, svc *service.Service, shutdownTimeout time.Duration) error {
	srv := &http.Server{
		Handler:           httpapi.New(svc),
		ReadHeaderTimeout: readHeaderTimeout,
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	var errs []error
	select {
	case <-ctx.Done():
	case err := <-serveErr:
		errs = append(errs, fmt.Errorf("serve: %w", err))
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	svc.StopAccepting()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
	}
	if err := svc.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, err)
	}
	if len(errs) == 0 {
		if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
			errs = append(errs, fmt.Errorf("serve: %w", err))
		}
	}
	return errors.Join(errs...)
}
