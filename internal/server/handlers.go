package server

import (
	"encoding/json"
	"net/http"

	st "github.com/psidh/helios/internal/store"
)

type Request struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	TTL   *int64 `json:"ttl"`
}

type Handler struct {
	store *st.Store
}

func NewHandler(store *st.Store) *Handler {
	return &Handler{
		store: store,
	}
}

func (h *Handler) PutHandler(w http.ResponseWriter, r *http.Request) {

	var req Request

	err := json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		WriteJSON(w, http.StatusBadRequest, map[string]string{
			"error": "bad request",
		})
	}

	if req.Key == "" {
		WriteJSON(w, http.StatusBadRequest, map[string]string{
			"error": "bad request",
		})
	}

	ttl := int64(0)

	if req.TTL != nil {
		ttl = *req.TTL
	}
	h.store.Put(req.Key, req.Value, ttl)

	WriteJSON(w, http.StatusCreated, map[string]string{
		"status":  "ok",
		"message": "key stored",
	})
}

func (h *Handler) GetHandler(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodGet {
		WriteJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "method not allowed",
		})
	}

	key := r.URL.Query().Get("key")

	if key == "" {
		WriteJSON(w, http.StatusNotFound, map[string]string{
			"error": "key not found",
		})
	}

	value, ok := h.store.Get(key)

	if !ok {
		WriteJSON(w, http.StatusNotFound, map[string]string{
			"error": "key not found",
		})
	}

	WriteJSON(w, http.StatusOK, map[string]string{
		"key":   key,
		"value": value,
	})
}

func (h *Handler) DeleteHandler(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodDelete {
		WriteJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "method not allowed",
		})
	}

	var req Request

	err := json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		WriteJSON(w, http.StatusNotFound, map[string]string{
			"error": "key not found",
		})
	}

	if req.Key == "" {
		WriteJSON(w, http.StatusNotFound, map[string]string{
			"error": "key not found",
		})
	}

	h.store.Delete(req.Key)

	WriteJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"message": "key deleted",
	})
}

func HealthHandler(w http.ResponseWriter, r *http.Request) {

	WriteJSON(w, http.StatusOK, map[string]string{
		"status": "up",
	})
}

func WriteJSON(
	w http.ResponseWriter,
	status int,
	data interface{},
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}
