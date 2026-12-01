package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"sis/internal/task"
)

const maxRequestBytes = 1 << 20

type handler struct {
	service *task.Service
	pool    *task.WorkerPool
}

type taskState struct {
	ID     string      `json:"id"`
	Status task.Status `json:"status"`
	Result *taskResult `json:"result,omitempty"`
	Error  string      `json:"error,omitempty"`
}

type taskResult struct {
	Words       int `json:"words"`
	Runes       int `json:"runes"`
	UniqueWords int `json:"unique_words"`
}

func NewHandler(service *task.Service, pool *task.WorkerPool) http.Handler {
	h := handler{service: service, pool: pool}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", h.create)
	mux.HandleFunc("GET /tasks/{id}", h.retrieve)
	return mux
}

func (h handler) create(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Text string `json:"text"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeDecodeError(w, err)
		return
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		writeDecodeError(w, err)
		return
	}
	if err := task.ValidateInput(input.Text); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	created, err := h.pool.CreateAndSubmit(input.Text)
	switch {
	case err == nil:
		w.Header().Set("Location", "/tasks/"+created.ID)
		writeJSON(w, http.StatusAccepted, taskState{ID: created.ID, Status: created.Status})
	case errors.Is(err, task.ErrQueueFull), errors.Is(err, task.ErrPoolStopped):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "could not create task")
	}
}

func (h handler) retrieve(w http.ResponseWriter, r *http.Request) {
	t, err := h.service.GetTask(r.PathValue("id"))
	switch {
	case errors.Is(err, task.ErrNotFound):
		writeError(w, http.StatusNotFound, "task not found")
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "could not retrieve task")
		return
	}

	response := taskState{ID: t.ID, Status: t.Status, Error: t.Failure}
	if t.Status == task.StatusCompleted {
		response.Result = &taskResult{Words: t.Result.Words, Runes: t.Result.Runes, UniqueWords: t.Result.UniqueWords}
	}
	writeJSON(w, http.StatusOK, response)
}

func writeDecodeError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "request body is too large")
		return
	}
	writeError(w, http.StatusBadRequest, "expected a single JSON object with a text field")
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, struct {
		Error string `json:"error"`
	}{Error: message})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
