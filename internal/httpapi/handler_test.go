package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"

	"sis/internal/task"
)

type gatedAnalyzer struct {
	started chan<- struct{}
	release <-chan struct{}
}

func (a gatedAnalyzer) Process(input string) (task.Result, error) {
	a.started <- struct{}{}
	<-a.release
	return (task.TextAnalyzer{}).Process(input)
}

func TestTaskRoutes(t *testing.T) {
	service := task.NewService(task.NewMemoryStore(), task.TextAnalyzer{})
	pool, err := task.NewWorkerPool(service, 2, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Shutdown()
	handler := NewHandler(service, pool)

	for _, tc := range []struct {
		name, method, path, body string
		status                   int
	}{
		{"missing", "GET", "/tasks/missing", "", http.StatusNotFound},
		{"method", "PUT", "/tasks", "", http.StatusMethodNotAllowed},
		{"empty text", "POST", "/tasks", `{"text":"  "}`, http.StatusBadRequest},
		{"bad JSON", "POST", "/tasks", `{"text":`, http.StatusBadRequest},
		{"two objects", "POST", "/tasks", `{"text":"Go"} {}`, http.StatusBadRequest},
		{"large body", "POST", "/tasks", `{"text":"` + strings.Repeat("a", maxRequestBytes) + `"}`, http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := request(handler, tc.method, tc.path, tc.body)
			if rec.Code != tc.status {
				t.Fatalf("got %d, want %d: %s", rec.Code, tc.status, rec.Body.String())
			}
		})
	}
	if len(service.ListTasks()) != 0 {
		t.Fatal("rejected requests created tasks")
	}
}

func TestAsyncTaskAndFullQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{}, 3)
		release := make(chan struct{})
		service := task.NewService(task.NewMemoryStore(), gatedAnalyzer{started, release})
		pool, err := task.NewWorkerPool(service, 2, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Shutdown()
		released := false
		defer func() {
			if !released {
				close(release)
			}
		}()
		handler := NewHandler(service, pool)

		var activeIDs []string
		for range 2 {
			ctx, cancel := context.WithCancel(context.Background())
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(ctx, "POST", "/tasks", strings.NewReader(`{"text":"Go go world"}`))
			handler.ServeHTTP(rec, req)
			cancel()
			created := decodeTask(t, rec, http.StatusAccepted)
			if created.ID == "" || created.Status != task.StatusQueued ||
				rec.Header().Get("Location") != "/tasks/"+created.ID {
				t.Fatalf("unexpected create response: %s", rec.Body.String())
			}
			activeIDs = append(activeIDs, created.ID)
			synctest.Wait()
			select {
			case <-started:
			default:
				t.Fatal("task did not reach analyzer")
			}
			got := decodeTask(t, request(handler, "GET", "/tasks/"+created.ID, ""), http.StatusOK)
			if got.ID != created.ID || got.Status != task.StatusProcessing || got.Result != nil {
				t.Fatalf("unexpected processing response: %+v", got)
			}
		}
		queued := decodeTask(t, request(handler, "POST", "/tasks", `{"text":"Go go world"}`), http.StatusAccepted)
		full := request(handler, "POST", "/tasks", `{"text":"extra"}`)
		if full.Code != http.StatusServiceUnavailable || !strings.Contains(full.Body.String(), "queue is full") {
			t.Fatalf("unexpected full response: %d %s", full.Code, full.Body.String())
		}
		if len(service.ListTasks()) != 3 {
			t.Fatal("rejected request created a task")
		}

		pool.StopAccepting()
		stopped := request(handler, "POST", "/tasks", `{"text":"too late"}`)
		if stopped.Code != http.StatusServiceUnavailable || !strings.Contains(stopped.Body.String(), "worker pool has stopped") {
			t.Fatalf("unexpected shutdown response: %d %s", stopped.Code, stopped.Body.String())
		}
		if len(service.ListTasks()) != 3 {
			t.Fatal("request during shutdown created a task")
		}

		close(release)
		released = true
		if err := pool.Shutdown(); err != nil {
			t.Fatal(err)
		}
		for _, id := range append(activeIDs, queued.ID) {
			got := decodeTask(t, request(handler, "GET", "/tasks/"+id, ""), http.StatusOK)
			if got.ID != id || got.Status != task.StatusCompleted || got.Result == nil ||
				*got.Result != (taskResult{Words: 3, Runes: 11, UniqueWords: 2}) {
				t.Fatalf("unexpected completed response: %+v", got)
			}
		}
	})
}

func TestConcurrentTaskRequests(t *testing.T) {
	const clients = 16
	service := task.NewService(task.NewMemoryStore(), task.TextAnalyzer{})
	pool, err := task.NewWorkerPool(service, 2, clients)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pool.Shutdown(); err != nil {
			t.Error(err)
		}
	})

	handler := NewHandler(service, pool)
	var ids [clients]string
	t.Run("clients", func(t *testing.T) {
		for i := range clients {
			t.Run(fmt.Sprintf("client-%d", i+1), func(t *testing.T) {
				t.Parallel()

				// Each task has a different expected result.
				body := fmt.Sprintf(`{"text":%q}`, strings.Repeat("Go ", i)+"Go")
				rec := request(handler, "POST", "/tasks", body)
				created := decodeTask(t, rec, http.StatusAccepted)
				if created.ID == "" || created.Status != task.StatusQueued {
					t.Fatalf("unexpected create response: %+v", created)
				}
				ids[i] = created.ID

				location := rec.Header().Get("Location")
				if location != "/tasks/"+created.ID {
					t.Fatalf("unexpected Location: %q", location)
				}
				got := decodeTask(t, request(handler, "GET", location, ""), http.StatusOK)
				if got.ID != created.ID {
					t.Fatalf("got ID %q, want %q", got.ID, created.ID)
				}
				switch got.Status {
				case task.StatusQueued, task.StatusProcessing:
					if got.Result != nil {
						t.Errorf("unfinished task returned a result: %+v", got)
					}
				case task.StatusCompleted:
					// The final result is checked below after the pool drains.
				default:
					t.Errorf("unexpected task state: %+v", got)
				}
			})
		}
	})

	if err := pool.Shutdown(); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool, clients)
	for i, id := range ids {
		if id == "" || seen[id] {
			t.Errorf("missing or duplicate task ID for client %d: %q", i+1, id)
			continue
		}
		seen[id] = true
		got := decodeTask(t, request(handler, "GET", "/tasks/"+id, ""), http.StatusOK)
		want := taskResult{Words: i + 1, Runes: 3*i + 2, UniqueWords: 1}
		if got.ID != id || got.Status != task.StatusCompleted || got.Result == nil || *got.Result != want {
			t.Errorf("task %q: got %s (result %v), want completed with %+v", id, got.Status, got.Result, want)
		}
	}
	if got := len(service.ListTasks()); got != clients {
		t.Errorf("stored %d tasks, want %d", got, clients)
	}
}

func request(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func decodeTask(t *testing.T, rec *httptest.ResponseRecorder, status int) taskState {
	t.Helper()
	if rec.Code != status || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("unexpected response: %d %s", rec.Code, rec.Body.String())
	}
	var state taskState
	if err := json.Unmarshal(rec.Body.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	return state
}
