package task

import (
	"errors"
	"sync"
	"testing"
	"testing/synctest"
)

type gatedAnalyzer struct {
	started chan<- string
	release <-chan struct{}
}

func (a gatedAnalyzer) Process(input string) (Result, error) {
	a.started <- input
	<-a.release
	return (TextAnalyzer{}).Process(input)
}

func TestWorkerPoolQueueAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan string, 4)
		release := make(chan struct{})
		service := NewService(NewMemoryStore(), gatedAnalyzer{started, release})
		pool, err := NewWorkerPool(service, 2, 1)
		if err != nil {
			t.Fatal(err)
		}
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		defer func() {
			unblock()
			if err := pool.Shutdown(); err != nil {
				t.Error(err)
			}
		}()

		inputs := []string{"one", "Go go GO", "Привет, мир!", "later"}
		wantResults := []Result{{1, 3, 1}, {3, 8, 1}, {2, 12, 2}}
		tasks := make([]*Task, 0, len(inputs))
		for _, input := range inputs {
			created, err := service.CreateTask(input)
			if err != nil {
				t.Fatal(err)
			}
			tasks = append(tasks, created)
		}
		for _, created := range tasks[:2] {
			if err := pool.Submit(created.ID); err != nil {
				t.Fatal(err)
			}
			// Дожидаемся, пока воркер заберёт задачу и упрётся в барьер.
			synctest.Wait()
		}

		seen := make(map[string]bool)
		for range 2 {
			select {
			case input := <-started:
				seen[input] = true
			default:
				t.Fatal("two tasks did not start before either could finish")
			}
		}
		if !seen[inputs[0]] || !seen[inputs[1]] {
			t.Fatalf("unexpected active tasks: %v", seen)
		}
		if err := pool.Submit(tasks[2].ID); err != nil {
			t.Fatal(err)
		}
		for _, created := range tasks[:3] {
			if err := pool.Submit(created.ID); !errors.Is(err, ErrInvalidTransition) {
				t.Errorf("duplicate submission for %s: %v", created.ID, err)
			}
		}
		if _, err := service.ProcessTask(tasks[2].ID); !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("synchronous processing of queued task: %v", err)
		}
		if err := pool.Submit("missing"); !errors.Is(err, ErrNotFound) {
			t.Errorf("missing task submission: %v", err)
		}
		if err := pool.Submit(tasks[3].ID); !errors.Is(err, ErrQueueFull) {
			t.Errorf("full queue: %v", err)
		}
		for i, want := range []Status{StatusProcessing, StatusProcessing, StatusQueued, StatusPending} {
			got, err := service.GetTask(tasks[i].ID)
			if err != nil || got.Status != want {
				t.Errorf("task %d: got %v (%v), want %s", i, got, err, want)
			}
		}

		stopped := make(chan error, 1)
		go func() { stopped <- pool.Shutdown() }()
		synctest.Wait()
		select {
		case err := <-stopped:
			t.Fatalf("shutdown returned while workers were active: %v", err)
		default:
		}
		if err := pool.Submit(tasks[3].ID); !errors.Is(err, ErrPoolStopped) {
			t.Errorf("submission during shutdown: %v", err)
		}
		unblock()
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
		for i, got := range service.ListTasks() {
			if i == 3 {
				if got.Status != StatusPending {
					t.Errorf("rejected task changed: %+v", got)
				}
				continue
			}
			if got.Status != StatusCompleted || got.Result != wantResults[i] {
				t.Errorf("task %d after shutdown: %+v", i, got)
			}
		}
		if err := pool.Submit(tasks[3].ID); !errors.Is(err, ErrPoolStopped) {
			t.Errorf("submission after shutdown: %v", err)
		}
	})
}

func TestWorkerPoolFailure(t *testing.T) {
	service := NewService(NewMemoryStore(), failingProcessor{})
	pool, err := NewWorkerPool(service, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Shutdown()

	created, err := service.CreateTask("fail")
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Submit(created.ID); err != nil {
		t.Fatal(err)
	}
	if err := pool.Shutdown(); err != nil {
		t.Fatal(err)
	}
	got, err := service.GetTask(created.ID)
	if err != nil || got.Status != StatusFailed || got.Failure != "boom" || got.Result != (Result{}) {
		t.Fatalf("failed task: %+v (%v)", got, err)
	}
}

func TestWorkerPoolConcurrentClients(t *testing.T) {
	const count = 32
	service := NewService(NewMemoryStore(), TextAnalyzer{})
	pool, err := NewWorkerPool(service, 3, count)
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	accepted := make(chan string, count)
	var clients sync.WaitGroup
	for range count {
		clients.Go(func() {
			<-start
			created, err := service.CreateTask("Go go")
			if err != nil {
				t.Error(err)
				return
			}
			switch err := pool.Submit(created.ID); {
			case err == nil:
				accepted <- created.ID
			case errors.Is(err, ErrPoolStopped):
			default:
				t.Errorf("unexpected submit error: %v", err)
			}
			if got, err := service.GetTask(created.ID); err != nil || got.Input != "Go go" {
				t.Errorf("concurrent read: %+v (%v)", got, err)
			}
			if len(service.ListTasks()) == 0 {
				t.Error("concurrent list omitted all tasks")
			}
		})
	}
	clients.Go(func() {
		<-start
		if err := pool.Shutdown(); err != nil {
			t.Error(err)
		}
	})
	close(start)
	clients.Wait()
	close(accepted)

	acceptedIDs := make(map[string]bool)
	for id := range accepted {
		acceptedIDs[id] = true
	}
	tasks := service.ListTasks()
	if len(tasks) != count {
		t.Fatalf("got %d tasks, want %d unique tasks", len(tasks), count)
	}
	for _, got := range tasks {
		if acceptedIDs[got.ID] {
			if got.Status != StatusCompleted || got.Result != (Result{2, 5, 1}) {
				t.Errorf("accepted task was lost or corrupted: %+v", got)
			}
		} else if got.Status != StatusPending || got.Result != (Result{}) {
			t.Errorf("rejected task changed: %+v", got)
		}
	}
}

func TestWorkerPoolRejectsCompletedTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := newService()
		pool, err := NewWorkerPool(service, 2, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Shutdown()

		created, err := service.CreateTask("hello")
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Submit(created.ID); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := pool.Submit(created.ID); !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("resubmission of completed task: %v", err)
		}
	})
}
