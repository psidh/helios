package server

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	st "github.com/psidh/helios/internal/cache"
	"github.com/psidh/helios/internal/wal"
)

type Request struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	TTL   *int64 `json:"ttl"`
}

type Handler struct {
	cache      st.Cache
	walManager *wal.Manager
}

func NewHandler(cache st.Cache, _wal *wal.Manager) *Handler {
	return &Handler{
		cache:      cache,
		walManager: _wal,
	}
}

func (h *Handler) PutHandler(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodPut {
		WriteJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "method not allowed",
		})
		return
	}

	var req Request

	err := json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		WriteJSON(w, http.StatusBadRequest, map[string]string{
			"error": "bad request",
		})
		return
	}

	if req.Key == "" {
		WriteJSON(w, http.StatusBadRequest, map[string]string{
			"error": "key required",
		})
		return
	}

	ttl := int64(0)

	if req.TTL != nil {
		ttl = *req.TTL
	}

	expiresAt := int64(0)

	if ttl != 0 {
		expiresAt = time.Now().Add(time.Duration(ttl) * time.Second).Unix()
	}

	record := wal.Record{
		Op:        "PUT",
		Key:       req.Key,
		Value:     req.Value,
		ExpiresAt: expiresAt,
	}

	err = h.walManager.Append(record)

	if err != nil {
		WriteJSON(
			w,
			http.StatusInternalServerError,
			map[string]string{
				"error": "wal failure",
			},
		)
		return
	}
	h.cache.Put(req.Key, req.Value, ttl)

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
		return
	}

	key := r.URL.Query().Get("key")

	if key == "" {
		WriteJSON(w, http.StatusBadRequest, map[string]string{
			"error": "key required",
		})
		return
	}

	value, ok := h.cache.Get(key)

	if !ok {
		WriteJSON(w, http.StatusNotFound, map[string]string{
			"error": "key not found",
		})
		return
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
		return
	}

	var req Request

	err := json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		WriteJSON(w, http.StatusBadRequest, map[string]string{
			"error": "bad request",
		})
		return
	}

	if req.Key == "" {
		WriteJSON(w, http.StatusBadRequest, map[string]string{
			"error": "key required",
		})
		return
	}

	record := wal.Record{
		Op:  "DELETE",
		Key: req.Key,
	}

	err = h.walManager.Append(record)

	if err != nil {
		WriteJSON(
			w,
			http.StatusInternalServerError,
			map[string]string{
				"error": "wal failure",
			},
		)
		return
	}
	h.cache.Delete(req.Key)

	WriteJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"message": "key deleted",
	})
}

func HealthHandler(w http.ResponseWriter, _ *http.Request) {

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

	err := json.NewEncoder(w).Encode(data)
	if err != nil {
		log.Println(err.Error())
	}
}
