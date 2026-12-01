// Команда sis-http запускает HTTP API анализатора текста.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis/internal/httpapi"
	"sis/internal/task"
)

const (
	taskTimeout     = 5 * time.Second
	shutdownTimeout = 10 * time.Second
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	stopSignal, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	workerContext, cancelWorkers := context.WithCancel(context.Background())
	defer cancelWorkers()

	service := task.NewService(task.NewMemoryStore(), task.TextAnalyzer{})
	pool, err := task.NewWorkerPoolWithContext(workerContext, service, 2, 4, taskTimeout)
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr:              "127.0.0.1:8080",
		Handler:           httpapi.NewHandler(service, pool),
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverResult := make(chan error, 1)
	go func() {
		log.Printf("HTTP API: http://%s", server.Addr)
		err := server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serverResult <- err
	}()

	var serveErr error
	select {
	case <-stopSignal.Done():
		stop() // Повторный сигнал снова может завершить процесс обычным способом.
		log.Print("Начинается остановка HTTP-сервера и пула")
	case serveErr = <-serverResult:
		// Ошибка запуска сервера тоже требует остановки пула.
		return errors.Join(serveErr, shutdown(server, pool, cancelWorkers))
	}

	shutdownErr := shutdown(server, pool, cancelWorkers)
	return errors.Join(shutdownErr, <-serverResult)
}

func shutdown(server *http.Server, pool *task.WorkerPool, cancelWorkers context.CancelFunc) error {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	pool.StopAccepting()
	httpErr := server.Shutdown(ctx)
	if httpErr != nil {
		cancelWorkers()
		httpErr = errors.Join(fmt.Errorf("stop HTTP server: %w", httpErr), server.Close())
	}

	if err := pool.Wait(ctx); err != nil {
		cancelWorkers()
		return errors.Join(httpErr, fmt.Errorf("stop worker pool: %w", err))
	}
	return httpErr
}
