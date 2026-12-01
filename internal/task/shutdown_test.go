package task

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestStopAcceptingDrainsQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan string, 3)
		release := make(chan struct{})
		service := NewService(NewMemoryStore(), gatedAnalyzer{started, release})
		pool, err := NewWorkerPool(service, 2, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Shutdown()
		defer close(release)

		for range 2 {
			if _, err := pool.CreateAndSubmit("one"); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		queued, err := pool.CreateAndSubmit("Go go world")
		if err != nil {
			t.Fatal(err)
		}
		pool.StopAccepting()
		pool.StopAccepting()
		if _, err := pool.CreateAndSubmit("too late"); !errors.Is(err, ErrPoolStopped) {
			t.Fatalf("submission during shutdown: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := pool.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected timeout while workers were blocked: %v", err)
		}
		for range 3 {
			release <- struct{}{}
		}
		if err := pool.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		got, err := service.GetTask(queued.ID)
		if err != nil || got.Status != StatusCompleted || got.Result != (Result{3, 11, 2}) {
			t.Fatalf("queued task after shutdown: %+v, %v", got, err)
		}
	})
}
