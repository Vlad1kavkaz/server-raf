package httpapi

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"server/internal/store"

	"github.com/go-chi/chi/v5"
)

type SessionsHandler struct{ Store *store.Store }

func (h *SessionsHandler) Routes() chi.Router {
	r := chi.NewRouter()
	r.Get("/", h.list)
	return r
}

func (h *SessionsHandler) list(w http.ResponseWriter, r *http.Request) {
	p := store.ListParams{
		Q:      strings.TrimSpace(r.URL.Query().Get("q")),
		State:  strings.TrimSpace(r.URL.Query().Get("state")),
		Period: strings.TrimSpace(r.URL.Query().Get("period")),
		Sort:   strings.TrimSpace(r.URL.Query().Get("sort")),
	}
	p.Page, _ = strconv.Atoi(r.URL.Query().Get("page"))
	p.Limit, _ = strconv.Atoi(r.URL.Query().Get("limit"))

	items, err := h.Store.ListSessions(r.Context(), p)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(items)
}
