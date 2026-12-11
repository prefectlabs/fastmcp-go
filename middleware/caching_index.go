package middleware

import (
	"container/list"
	"sync"
)

// indexedKey is one entry the middleware wrote to the store.
type indexedKey struct{ collection, key string }

// entryIndex remembers the entries the middleware wrote, oldest first, so
// that their number stays below a limit. A store.Store cannot list or
// evict, and a cache keyed by request arguments grows without bound
// unless something removes the oldest entries.
type entryIndex struct {
	mu    sync.Mutex
	limit int
	order *list.List
	byKey map[indexedKey]*list.Element
}

func newEntryIndex(limit int) *entryIndex {
	return &entryIndex{limit: limit, order: list.New(), byKey: map[indexedKey]*list.Element{}}
}

// add records a written entry and returns the entries now over the limit,
// which the caller deletes from the store.
func (x *entryIndex) add(k indexedKey) []indexedKey {
	x.mu.Lock()
	defer x.mu.Unlock()
	if e, ok := x.byKey[k]; ok {
		x.order.MoveToBack(e)
	} else {
		x.byKey[k] = x.order.PushBack(k)
	}
	var over []indexedKey
	for x.limit > 0 && x.order.Len() > x.limit {
		oldest, _ := x.order.Remove(x.order.Front()).(indexedKey)
		delete(x.byKey, oldest)
		over = append(over, oldest)
	}
	return over
}

// forget drops an entry that is gone from the store.
func (x *entryIndex) forget(k indexedKey) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if e, ok := x.byKey[k]; ok {
		x.order.Remove(e)
		delete(x.byKey, k)
	}
}
