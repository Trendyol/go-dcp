package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// GetJSON reads and unmarshals a JSON-encoded state entry.
// When the key does not exist, it returns (zero, 0, false, nil).
func GetJSON[T any](ctx context.Context, s Storage, key string) (T, uint64, bool, error) {
	var zero T
	if s == nil {
		return zero, 0, false, ErrDisabled
	}
	entry, err := s.Get(ctx, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return zero, 0, false, nil
		}
		return zero, 0, false, err
	}
	if entry == nil || !entry.Exists {
		return zero, 0, false, nil
	}
	var val T
	if err := json.Unmarshal(entry.Value, &val); err != nil {
		return zero, entry.Cas, true, fmt.Errorf("storage: unmarshal key %q: %w", key, err)
	}
	return val, entry.Cas, true, nil
}

// CreateJSON marshals val as JSON and atomically creates key if it does not already exist.
func CreateJSON[T any](ctx context.Context, s Storage, key string, val T, opts ...WriteOption) (uint64, error) {
	if s == nil {
		return 0, ErrDisabled
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return 0, fmt.Errorf("storage: marshal key %q: %w", key, err)
	}
	return s.Create(ctx, key, raw, opts...)
}

// SetJSON marshals val as JSON and stores it at key (honoring optional WithCAS / WithTTL).
func SetJSON[T any](ctx context.Context, s Storage, key string, val T, opts ...WriteOption) (uint64, error) {
	if s == nil {
		return 0, ErrDisabled
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return 0, fmt.Errorf("storage: marshal key %q: %w", key, err)
	}
	return s.Set(ctx, key, raw, opts...)
}

// UpdateJSON performs an optimistic CAS read-modify-write loop on a JSON-encoded state entry.
func UpdateJSON[T any](
	ctx context.Context,
	s Storage,
	key string,
	fn func(cur T, exists bool) (next T, write bool, err error),
	opts ...WriteOption,
) (T, uint64, error) {
	var zero T
	if s == nil {
		return zero, 0, ErrDisabled
	}
	if fn == nil {
		return zero, 0, fmt.Errorf("%w: update callback cannot be nil", ErrInvalidOption)
	}

	var finalVal T
	entry, err := s.Update(ctx, key, func(cur *Entry) ([]byte, bool, error) {
		var current T
		exists := cur != nil && cur.Exists
		if exists {
			if uErr := json.Unmarshal(cur.Value, &current); uErr != nil {
				return nil, false, fmt.Errorf("storage: unmarshal key %q: %w", key, uErr)
			}
		}
		nextVal, write, fnErr := fn(current, exists)
		if fnErr != nil {
			return nil, false, fnErr
		}
		if !write {
			finalVal = current
			return nil, false, nil
		}
		raw, mErr := json.Marshal(nextVal)
		if mErr != nil {
			return nil, false, fmt.Errorf("storage: marshal key %q: %w", key, mErr)
		}
		finalVal = nextVal
		return raw, true, nil
	}, opts...)
	if err != nil {
		return zero, 0, err
	}
	if entry == nil {
		return finalVal, 0, nil
	}
	return finalVal, entry.Cas, nil
}
