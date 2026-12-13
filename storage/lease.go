package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const (
	minLeaseRetentionTTL = 24 * time.Hour
	maxLeaseRetentionTTL = 30 * 24 * time.Hour
	maxLeaseTTL          = maxLeaseRetentionTTL - minLeaseRetentionTTL
)

// LeaseRecord is the JSON document persisted for a distributed connector lease.
type LeaseRecord struct {
	AcquiredAt   time.Time `json:"acquiredAt,omitempty"`
	ExpiresAt    time.Time `json:"expiresAt,omitempty"`
	Owner        string    `json:"owner,omitempty"`
	FencingToken uint64    `json:"fencingToken"`
	Released     bool      `json:"released,omitempty"`
}

// LeaseHandle identifies an acquired lease held by a specific owner and CAS version.
type LeaseHandle struct {
	Key    string
	Record LeaseRecord
	Cas    uint64
}

// LeaseManager provides CAS-backed, TTL-bounded distributed leases on top of Storage.
// Lease documents use a retention TTL strictly longer than the logical lease TTL
// (minimum 24h buffer, logical lease TTL capped at 29d so retention stays within
// Couchbase's 30d relative TTL window) and record released tombstones on Release so
// FencingToken stays strictly monotonic across normal releases and crash-recovery
// takeovers while still expiring cleanly if a connector is decommissioned.
// Logical ExpiresAt comparisons assume NTP-synced clocks.
type LeaseManager struct {
	store Storage
	nowFn func() time.Time
}

// NewLeaseManager wraps a Storage instance with distributed lease helpers.
func NewLeaseManager(store Storage) *LeaseManager {
	return &LeaseManager{
		store: store,
		nowFn: time.Now,
	}
}

func (m *LeaseManager) now() time.Time {
	if m != nil && m.nowFn != nil {
		return m.nowFn().UTC()
	}
	return time.Now().UTC()
}

func leaseRetentionTTL(ttl time.Duration) time.Duration {
	ret := minLeaseRetentionTTL
	if ttl > 0 {
		if ttl >= maxLeaseRetentionTTL/24 {
			ret = maxLeaseRetentionTTL
		} else if scaled := ttl * 24; scaled > ret {
			ret = scaled
		}
	}
	if ret > maxLeaseRetentionTTL {
		return maxLeaseRetentionTTL
	}
	return ret
}

func validateLeaseTTL(ttl time.Duration) error {
	if ttl <= 0 || ttl > maxLeaseTTL {
		return fmt.Errorf("%w: lease ttl must be > 0 and <= %s, got %s", ErrInvalidOption, maxLeaseTTL, ttl)
	}
	return nil
}

func validateLeaseHandle(handle *LeaseHandle) error {
	if handle == nil || handle.Key == "" || handle.Record.Owner == "" ||
		handle.Cas == 0 || handle.Record.FencingToken == 0 || handle.Record.Released {
		return fmt.Errorf(
			"%w: invalid lease handle (requires non-empty key, owner, non-zero cas, positive fencingToken, and unreleased state)",
			ErrInvalidOption,
		)
	}
	return nil
}

// Inspect reads the current lease document at key.
func (m *LeaseManager) Inspect(ctx context.Context, key string) (*LeaseRecord, uint64, bool, error) {
	if m == nil || m.store == nil {
		return nil, 0, false, ErrDisabled
	}
	rec, cas, exists, err := GetJSON[LeaseRecord](ctx, m.store, key)
	if err != nil || !exists {
		return nil, cas, exists, err
	}
	return &rec, cas, true, nil
}

// Acquire acquires a lease at key or returns ErrLeaseHeld if another owner currently
// holds a live lease.
func (m *LeaseManager) Acquire(
	ctx context.Context,
	key string,
	owner string,
	ttl time.Duration,
	opts ...WriteOption,
) (*LeaseHandle, error) {
	handle, ok, err := m.TryAcquire(ctx, key, owner, ttl, opts...)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrLeaseHeld
	}
	return handle, nil
}

// TryAcquire attempts to acquire (or re-acquire if released, expired, or already owned)
// a lease at key. It returns (handle, true, nil) on acquisition, (nil, false, nil) when
// another owner currently holds a live lease, or an error on I/O/validation failure.
// Every newly acquired handle receives a strictly incremented FencingToken.
func (m *LeaseManager) TryAcquire(
	ctx context.Context,
	key string,
	owner string,
	ttl time.Duration,
	opts ...WriteOption,
) (*LeaseHandle, bool, error) {
	if m == nil || m.store == nil {
		return nil, false, ErrDisabled
	}
	if owner == "" {
		return nil, false, fmt.Errorf("%w: lease owner cannot be empty", ErrInvalidOption)
	}
	if err := validateLeaseTTL(ttl); err != nil {
		return nil, false, err
	}

	callerOpts, err := ResolveWriteOptions(opts)
	if err != nil {
		return nil, false, err
	}
	if callerOpts.Cas != 0 {
		return nil, false, fmt.Errorf("%w: WithCAS is not supported on TryAcquire", ErrInvalidOption)
	}
	if callerOpts.TTL != 0 {
		return nil, false, fmt.Errorf("%w: WithTTL is managed by TryAcquire ttl argument", ErrInvalidOption)
	}

	retentionTTL := leaseRetentionTTL(ttl)
	var acquired LeaseRecord
	won := false
	entry, err := m.store.Update(ctx, key, func(cur *Entry) ([]byte, bool, error) {
		now := m.now()
		var prev LeaseRecord
		hasPrev := cur != nil && cur.Exists
		if hasPrev {
			if uErr := json.Unmarshal(cur.Value, &prev); uErr != nil {
				return nil, false, fmt.Errorf("storage: unmarshal lease %q: %w", key, uErr)
			}
			isLive := !prev.Released && prev.Owner != "" && prev.ExpiresAt.After(now)
			if isLive && prev.Owner != owner {
				won = false
				return nil, false, nil
			}
		}

		next := LeaseRecord{
			Owner:        owner,
			AcquiredAt:   now,
			ExpiresAt:    now.Add(ttl),
			FencingToken: prev.FencingToken + 1,
			Released:     false,
		}
		raw, mErr := json.Marshal(next)
		if mErr != nil {
			return nil, false, fmt.Errorf("storage: marshal lease %q: %w", key, mErr)
		}
		acquired = next
		won = true
		return raw, true, nil
	}, WithMaxCASRetries(callerOpts.MaxCASRetries), WithTTL(retentionTTL))
	if err != nil {
		return nil, false, err
	}
	if !won {
		return nil, false, nil
	}
	if entry == nil || entry.Cas == 0 {
		return nil, false, fmt.Errorf("%w: backend returned zero cas for acquired lease", ErrCASMismatch)
	}
	return &LeaseHandle{
		Key:    key,
		Record: acquired,
		Cas:    entry.Cas,
	}, true, nil
}

// Renew extends an existing lease only if it has not locally expired and is still
// owned by handle.Record.Owner with the same FencingToken and CAS.
func (m *LeaseManager) Renew(ctx context.Context, handle *LeaseHandle, ttl time.Duration) (*LeaseHandle, error) {
	if m == nil || m.store == nil {
		return nil, ErrDisabled
	}
	if err := validateLeaseHandle(handle); err != nil {
		return nil, err
	}
	if err := validateLeaseTTL(ttl); err != nil {
		return nil, err
	}

	now := m.now()
	if !handle.Record.ExpiresAt.After(now) {
		return nil, ErrLeaseNotOwned
	}

	next := handle.Record
	next.ExpiresAt = now.Add(ttl)
	next.Released = false

	raw, err := json.Marshal(next)
	if err != nil {
		return nil, fmt.Errorf("storage: marshal lease %q: %w", handle.Key, err)
	}
	newCas, err := m.store.Set(ctx, handle.Key, raw, WithCAS(handle.Cas), WithTTL(leaseRetentionTTL(ttl)))
	if err != nil {
		if errors.Is(err, ErrCASMismatch) || errors.Is(err, ErrNotFound) {
			return nil, ErrLeaseNotOwned
		}
		return nil, err
	}
	if newCas == 0 {
		return nil, fmt.Errorf("%w: backend returned zero cas for renewed lease", ErrCASMismatch)
	}
	return &LeaseHandle{
		Key:    handle.Key,
		Record: next,
		Cas:    newCas,
	}, nil
}

// Release transitions the lease to a released tombstone guarded by handle.Cas so a
// stale holder can never release another pod's lease and FencingToken stays monotonic.
func (m *LeaseManager) Release(ctx context.Context, handle *LeaseHandle) error {
	if m == nil || m.store == nil {
		return ErrDisabled
	}
	if err := validateLeaseHandle(handle); err != nil {
		return err
	}

	tombstone := LeaseRecord{
		FencingToken: handle.Record.FencingToken,
		Released:     true,
	}
	raw, err := json.Marshal(tombstone)
	if err != nil {
		return fmt.Errorf("storage: marshal lease tombstone %q: %w", handle.Key, err)
	}

	_, err = m.store.Set(ctx, handle.Key, raw, WithCAS(handle.Cas), WithTTL(minLeaseRetentionTTL))
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if errors.Is(err, ErrCASMismatch) {
		return ErrLeaseNotOwned
	}
	return err
}
