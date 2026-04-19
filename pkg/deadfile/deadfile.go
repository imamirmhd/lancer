// Package deadfile handles atomic persistence of permanently dead upstreams.
package deadfile

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

// DeadEntry represents a permanently dead upstream record.
type DeadEntry struct {
	URI         string `json:"uri"`
	LastFailure string `json:"last_failure"`
	FailCount   int    `json:"fail_count"`
	RemovedAt   string `json:"removed_at"`
}

// Writer handles atomic writes to the dead upstreams file.
type Writer struct {
	path string
	mu   sync.Mutex // serializes file operations only
}

// NewWriter creates a writer for the given file path.
func NewWriter(path string) *Writer {
	return &Writer{path: path}
}

// Append adds a dead entry to the file using atomic write (tmp + rename).
func (w *Writer) Append(entry DeadEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	entries, err := w.readExisting()
	if err != nil {
		return err
	}

	entries = append(entries, entry)
	return w.atomicWrite(entries)
}

func (w *Writer) readExisting() ([]DeadEntry, error) {
	data, err := os.ReadFile(w.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("deadfile: read %s: %w", w.path, err)
	}

	var entries []DeadEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("deadfile: parse %s: %w", w.path, err)
	}
	return entries, nil
}

func (w *Writer) atomicWrite(entries []DeadEntry) error {
	data, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return fmt.Errorf("deadfile: marshal: %w", err)
	}

	tmp := w.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return fmt.Errorf("deadfile: write tmp: %w", err)
	}

	if err := os.Rename(tmp, w.path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("deadfile: rename: %w", err)
	}
	return nil
}
