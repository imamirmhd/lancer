package connmgr

import (
	"sync"
	"testing"
)

func TestAcquireRelease(t *testing.T) {
	m := New(3)

	if !m.Acquire() {
		t.Fatal("first acquire should succeed")
	}
	if !m.Acquire() {
		t.Fatal("second acquire should succeed")
	}
	if !m.Acquire() {
		t.Fatal("third acquire should succeed")
	}
	if m.Acquire() {
		t.Fatal("fourth acquire should fail at limit 3")
	}

	if m.Current() != 3 {
		t.Errorf("current = %d, want 3", m.Current())
	}

	m.Release()
	if m.Current() != 2 {
		t.Errorf("current after release = %d, want 2", m.Current())
	}

	if !m.Acquire() {
		t.Fatal("acquire after release should succeed")
	}
}

func TestConcurrentAccess(t *testing.T) {
	m := New(100)
	var wg sync.WaitGroup

	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if m.Acquire() {
				defer m.Release()
			}
		}()
	}

	wg.Wait()

	if m.Current() != 0 {
		t.Errorf("current after all released = %d, want 0", m.Current())
	}
}
