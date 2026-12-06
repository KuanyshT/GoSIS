// Package api — HTTP-слой: тонкие обработчики поверх service и pool.
// Обработчики не обрабатывают задачи сами, только создают и ставят в пул.
package api

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"

	"textanalyzer-cp1/pool"
	"textanalyzer-cp1/service"
	"textanalyzer-cp1/task"
)

const maxBody = 1 << 20 // 1 МиБ

type handler struct {
	svc  *service.TaskService
	pool *pool.Pool
}

func NewHandler(svc *service.TaskService, p *pool.Pool) http.Handler {
	h := &handler{svc: svc, pool: p}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", h.create)
	mux.HandleFunc("GET /tasks/{id}", h.get)
	mux.HandleFunc("DELETE /tasks/{id}", h.cancel)
	return mux
}

type taskResponse struct {
	ID     string      `json:"id"`
	Status task.Status `json:"status"`
	Result task.Result `json:"result,omitempty"`
	Error  string      `json:"error,omitempty"`
}

func toResponse(t *task.Task) taskResponse {
	return taskResponse{ID: t.ID, Status: t.Status, Result: t.Result, Error: t.Error}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("api: запись ответа: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (h *handler) create(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var req struct {
		Text string `json:"text"`
	}
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) { // после JSON ничего быть не должно
		writeError(w, http.StatusBadRequest, "invalid JSON body: unexpected data after object")
		return
	}

	t, err := h.svc.CreateTask(req.Text)
	if errors.Is(err, task.ErrEmptyInput) {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	// Контекст запроса в задачу не передаётся: ею владеет пул.
	if err := h.pool.Submit(t.ID); err != nil {
		_ = h.svc.DeleteTask(t.ID) // задача не принята, не оставляем «сироту»
		if errors.Is(err, pool.ErrQueueFull) || errors.Is(err, pool.ErrPoolClosed) {
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	// Состояние на момент приёма; дальше задача меняется в фоне.
	writeJSON(w, http.StatusAccepted, taskResponse{ID: t.ID, Status: task.StatusQueued})
}

func (h *handler) get(w http.ResponseWriter, r *http.Request) {
	t, err := h.svc.GetTask(r.PathValue("id"))
	if err != nil {
		writeTaskError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toResponse(t))
}

func (h *handler) cancel(w http.ResponseWriter, r *http.Request) {
	t, err := h.pool.Cancel(r.PathValue("id"))
	if err != nil {
		writeTaskError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, toResponse(t))
}

func writeTaskError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, task.ErrTaskNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, task.ErrInvalidTransition):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}
