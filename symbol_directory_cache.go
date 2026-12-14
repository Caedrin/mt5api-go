package mt5

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

type symbolDirectorySnapshot struct {
	body       []byte
	generation uint64
}

type symbolDirectoryCache struct {
	mu       sync.Mutex
	snapshot *symbolDirectorySnapshot
	changes  atomic.Uint64
	// The SDK's trading and account sessions share invalidation, not data.
	sharedChanges *atomic.Uint64
}

type directoryLookupError struct{ error }

func (c *symbolDirectoryCache) generation() *atomic.Uint64 {
	if c.sharedChanges != nil {
		return c.sharedChanges
	}
	return &c.changes
}

func (s *accountSession) invalidateSymbolDirectory() {
	// Push callbacks run on the socket reader, which also delivers the directory
	// response. Do not acquire the cache lock from a callback.
	s.directory.generation().Add(1)
}

func (s *accountSession) readSymbolDirectory(ctx context.Context, stale *symbolDirectorySnapshot) (*symbolDirectorySnapshot, error) {
	cache := &s.directory
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		generation := cache.generation().Load()
		if current := cache.snapshot; current != nil && current != stale && current.generation == generation {
			return current, nil
		}
		body, err := s.snapshotRequest(ctx, cmdSymbolDirectory)
		if err != nil {
			return nil, err
		}
		if _, err := symbolDirectoryCount(body); err != nil {
			return nil, err
		}
		if cache.generation().Load() != generation {
			continue
		}
		cache.snapshot = &symbolDirectorySnapshot{body: body, generation: generation}
		return cache.snapshot, nil
	}
}

// withSymbolDirectory retries a lookup once with a freshly obtained directory
// when the requested instrument is missing. Concurrent misses against the
// same snapshot can reuse the replacement.
func (s *accountSession) withSymbolDirectory(ctx context.Context, lookup func([]byte) error) error {
	directory, err := s.readSymbolDirectory(ctx, nil)
	if err != nil {
		return err
	}
	var missing directoryLookupError
	if err = lookup(directory.body); !errors.As(err, &missing) {
		return err
	}
	directory, err = s.readSymbolDirectory(ctx, directory)
	if err != nil {
		return err
	}
	return lookup(directory.body)
}
