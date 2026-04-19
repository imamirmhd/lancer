package deadfile

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestAppendCreatesFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dead.json")

	w := NewWriter(path)
	err := w.Append(DeadEntry{
		URI:         "socks5://1.1.1.1:1080",
		LastFailure: "2024-01-01T00:00:00Z",
		FailCount:   3,
		RemovedAt:   "2024-01-01T00:00:00Z",
	})
	if err != nil {
		t.Fatalf("Append error: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}

	var entries []DeadEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	if entries[0].URI != "socks5://1.1.1.1:1080" {
		t.Errorf("uri = %q, want socks5://1.1.1.1:1080", entries[0].URI)
	}
}

func TestAppendMultiple(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dead.json")
	w := NewWriter(path)

	for i := 0; i < 3; i++ {
		err := w.Append(DeadEntry{
			URI:       "socks5://x.x.x.x:1080",
			FailCount: i + 1,
		})
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	data, _ := os.ReadFile(path)
	var entries []DeadEntry
	json.Unmarshal(data, &entries)

	if len(entries) != 3 {
		t.Fatalf("entries = %d, want 3", len(entries))
	}

	// No tmp file should remain.
	_, err := os.Stat(path + ".tmp")
	if err == nil {
		t.Error("temporary file should not exist after successful write")
	}
}

func TestAppendAtomicity(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dead.json")

	// Pre-populate with valid JSON.
	initial := []DeadEntry{{URI: "socks5://initial:1080", FailCount: 1}}
	data, _ := json.Marshal(initial)
	os.WriteFile(path, data, 0644)

	w := NewWriter(path)
	err := w.Append(DeadEntry{URI: "socks5://new:1080", FailCount: 2})
	if err != nil {
		t.Fatal(err)
	}

	data, _ = os.ReadFile(path)
	var entries []DeadEntry
	json.Unmarshal(data, &entries)

	if len(entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(entries))
	}
}
