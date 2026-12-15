package tick

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/errs"
)

// MemoryStore is a [Store] that keeps entries and run bookkeeping in memory.
// Schedulers in one process can share it, which makes it suitable for tests
// and for a single process that needs runtime schedules but not durability:
// its contents are lost when the process exits. The zero value is ready to
// use.
type MemoryStore struct {
	mu      sync.Mutex
	entries map[string]Entry
	fired   map[string]time.Time
}

var _ Store = (*MemoryStore)(nil)

func copyEntry(e Entry) Entry {
	e.Payload = slices.Clone(e.Payload)
	e.LastFired, e.NextRun = e.LastFired.UTC(), e.NextRun.UTC()
	return e
}

func sameMark(a, b Mark) bool {
	return a.LastFired.Equal(b.LastFired) && a.NextRun.Equal(b.NextRun)
}

// Entry implements [Store].
func (m *MemoryStore) Entry(_ context.Context, id string) (Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return Entry{}, errs.Wrap(ErrNotFound, "tick: entry "+id)
	}
	return copyEntry(e), nil
}

// Entries implements [Store].
func (m *MemoryStore) Entries(_ context.Context, namespace string) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var list []Entry
	for _, e := range m.entries {
		if e.Namespace == namespace {
			list = append(list, copyEntry(e))
		}
	}
	slices.SortFunc(list, func(a, b Entry) int { return cmp.Compare(a.ID, b.ID) })
	return list, nil
}

// Save implements [Store].
func (m *MemoryStore) Save(_ context.Context, e Entry, prev Mark) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.entries[e.ID]; ok && !sameMark(old.mark(), prev) {
		return false, nil
	}
	if m.entries == nil {
		m.entries = make(map[string]Entry)
	}
	m.entries[e.ID] = copyEntry(e)
	return true, nil
}

// Delete implements [Store].
func (m *MemoryStore) Delete(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.entries[id]; !ok {
		return errs.Wrap(ErrNotFound, "tick: entry "+id)
	}
	delete(m.entries, id)
	return nil
}

// Due implements [Store].
func (m *MemoryStore) Due(_ context.Context, until time.Time, handlers []string, limit int) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var due []Entry
	for _, e := range m.entries {
		if !e.Paused && !e.NextRun.IsZero() && !e.NextRun.After(until) && slices.Contains(handlers, e.Handler) {
			due = append(due, copyEntry(e))
		}
	}
	slices.SortFunc(due, func(a, b Entry) int {
		return cmp.Or(a.NextRun.Compare(b.NextRun), cmp.Compare(a.ID, b.ID))
	})
	return due[:min(len(due), max(limit, 0))], nil
}

// Advance implements [Store].
func (m *MemoryStore) Advance(_ context.Context, prev Entry, next Mark) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[prev.ID]
	if !ok || e.Paused || e.Spec != prev.Spec || e.Location != prev.Location || !sameMark(e.mark(), prev.mark()) {
		return false, nil
	}
	e.LastFired, e.NextRun = next.LastFired.UTC(), next.NextRun.UTC()
	m.entries[prev.ID] = e
	return true, nil
}

// LastFired implements [Store].
func (m *MemoryStore) LastFired(_ context.Context, job string) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fired[job], nil
}

// RecordFired implements [Store].
func (m *MemoryStore) RecordFired(_ context.Context, job string, at time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if last, ok := m.fired[job]; ok && !last.Before(at) {
		return false, nil
	}
	if m.fired == nil {
		m.fired = make(map[string]time.Time)
	}
	m.fired[job] = at.UTC()
	return true, nil
}
