package httpapi

import (
	"encoding/json"
	"net/http"
	"time"

	"server/internal/store"

	"github.com/go-chi/chi/v5"
)

type StreamHandler struct {
	Store *store.Store
}

func (h *StreamHandler) Routes() chi.Router {
	r := chi.NewRouter()
	r.Get("/", h.stream)
	return r
}

func (h *StreamHandler) stream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Connection", "keep-alive")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "stream unsupported", http.StatusInternalServerError)
		return
	}

	ch, cancel := h.Store.SubscribeNewSessions()
	defer cancel()

	// heartbeat, чтобы прокси не рубили соединение
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case row := <-ch:
			js, _ := json.Marshal(row)
			w.Write([]byte("event: new_session\n"))
			w.Write([]byte("data: "))
			w.Write(js)
			w.Write([]byte("\n\n"))
			flusher.Flush()
		case <-heartbeat.C:
			w.Write([]byte(": ping\n\n"))
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}
