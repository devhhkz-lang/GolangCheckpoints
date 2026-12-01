package task

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type waitingAnalyzer struct {
	started chan<- struct{}
}

func (a waitingAnalyzer) Process(input string) (Result, error) {
	return (TextAnalyzer{}).Process(input)
}

func (a waitingAnalyzer) ProcessContext(ctx context.Context, _ string) (Result, error) {
	a.started <- struct{}{}
	<-ctx.Done()
	return Result{}, ctx.Err()
}

func TestProcessingCancellationAndDeadline(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
		want   error
	}{
		{"cancel active task", true, context.Canceled},
		{"expire task timeout", false, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				started := make(chan struct{}, 1)
				service := NewService(NewMemoryStore(), waitingAnalyzer{started: started})
				pool, err := NewWorkerPoolWithContext(ctx, service, 2, 1, time.Second)
				if err != nil {
					cancel()
					t.Fatal(err)
				}
				defer pool.Shutdown()
				defer cancel()

				created, err := pool.CreateAndSubmit("Go go world")
				if err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				select {
				case <-started:
				default:
					t.Fatal("worker did not start processing")
				}
				active, err := service.GetTask(created.ID)
				if err != nil || active.Status != StatusProcessing {
					t.Fatalf("expected processing: %+v, %v", active, err)
				}

				if tc.cancel {
					cancel()
				}
				if err := pool.Shutdown(); err != nil {
					t.Fatal(err)
				}
				got, err := service.GetTask(created.ID)
				if err != nil || got.Status != StatusFailed ||
					got.Failure != tc.want.Error() || got.Result != (Result{}) {
					t.Fatalf("expected failed with %v: %+v, %v", tc.want, got, err)
				}
			})
		})
	}
}

func TestTextAnalyzerChecksCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := (TextAnalyzer{}).ProcessContext(ctx, "Go go world")
	if !errors.Is(err, context.Canceled) || got != (Result{}) {
		t.Fatalf("expected canceled analysis, got %+v, %v", got, err)
	}
}
