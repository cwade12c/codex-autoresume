package state

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestAtomicPersistenceAndConcurrentFlock(t *testing.T) {
	dir := t.TempDir()
	store := NewStore(filepath.Join(dir, "state.json"))

	// Concurrent modifications must not lose updates.
	const workers = 12
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		i := i
		go func() {
			defer wg.Done()
			tid := fmt.Sprintf("01a2b8f5-01c4-7d00-b64b-ae46f59d3a%02d", i)
			_, err := store.Modify(func(st *State) error {
				st.Threads[tid] = &ThreadState{
					ThreadID:    tid,
					Status:      StatusArmed,
					ExplicitArm: true,
					ArmedAt:     time.Now().UTC(),
					UpdatedAt:   time.Now().UTC(),
				}
				st.AddEvent(tid, "armed", "concurrent test")
				return nil
			})
			if err != nil {
				t.Errorf("Modify %d failed: %v", i, err)
			}
		}()
	}
	wg.Wait()

	// Simulate fresh restart by instantiating a new Store pointing to the same file.
	restarted := NewStore(filepath.Join(dir, "state.json"))
	st, err := restarted.Load()
	if err != nil {
		t.Fatalf("Load after restart failed: %v", err)
	}
	if len(st.Threads) != workers {
		t.Fatalf("expected %d persisted threads, got %d", workers, len(st.Threads))
	}
	if len(st.RecentEvents) != workers {
		t.Fatalf("expected %d events, got %d", workers, len(st.RecentEvents))
	}

	// Ring buffer caps RecentEvents at MaxRecentEvents.
	_, err = restarted.Modify(func(st *State) error {
		for i := 0; i < MaxRecentEvents+20; i++ {
			st.AddEvent("", "ping", fmt.Sprintf("evt-%d", i))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Modify ring buffer failed: %v", err)
	}
	st2, _ := restarted.Load()
	if len(st2.RecentEvents) != MaxRecentEvents {
		t.Fatalf("expected %d capped events, got %d", MaxRecentEvents, len(st2.RecentEvents))
	}
}
