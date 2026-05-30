package wal

import (
	"encoding/json"
	"os"
	"sync"
)

type Record struct {
	Op        string `json:"op"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	ExpiresAt int64  `json:"expiresAt"`
}
type Manager struct {
	mu   sync.Mutex
	file *os.File
}

func NewWAL(path string) (*Manager, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)

	if err != nil {
		return nil, err
	}
	return &Manager{
		mu:   sync.Mutex{},
		file: file,
	}, nil
}

func (w *Manager) Append(record Record) error {

	w.mu.Lock()
	defer w.mu.Unlock()

	err := json.NewEncoder(w.file).
		Encode(record)

	if err != nil {
		return err
	}

	return w.file.Sync()
}

func (w *Manager) Close() error {

	w.mu.Lock()
	defer w.mu.Unlock()

	return w.file.Close()
}
