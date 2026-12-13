package storage

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Trendyol/go-dcp/helpers"
)

const (
	// MaxCouchbaseKeyBytes is Couchbase KV's hard maximum document key length in bytes.
	MaxCouchbaseKeyBytes = 250

	// DefaultMaxCASRetries is the default retry ceiling for Update CAS loops.
	DefaultMaxCASRetries = 16

	// StateKeySegment separates connector state documents from go-dcp's own
	// checkpoint, reset, and membership keys under helpers.Prefix.
	StateKeySegment = "_state"

	defaultKeyMaxValueBytes = 64 * 1024
	defaultMaxWatchersCount = 32
	minWatchPollInterval    = 50 * time.Millisecond
)

var (
	ErrNotFound         = errors.New("storage: key not found")
	ErrAlreadyExists    = errors.New("storage: key already exists")
	ErrCASMismatch      = errors.New("storage: cas mismatch")
	ErrNotConnected     = errors.New("storage: couchbase client not connected")
	ErrClosed           = errors.New("storage: closed")
	ErrDisabled         = errors.New("storage: disabled")
	ErrReadOnly         = errors.New("storage: read-only mode")
	ErrInvalidKey       = errors.New("storage: invalid key")
	ErrInvalidNamespace = errors.New("storage: invalid namespace")
	ErrInvalidOption    = errors.New("storage: invalid option")
	ErrValueTooLarge    = errors.New("storage: value exceeds max size")
	ErrTooManyWatchers  = errors.New("storage: max active watchers limit reached")
	ErrMaxCASRetries    = errors.New("storage: exceeded max cas retries")
	ErrLeaseHeld        = errors.New("storage: lease held by another owner")
	ErrLeaseNotOwned    = errors.New("storage: lease not owned by caller")
)

// Entry represents a stored connector state document and its Couchbase CAS token.
type Entry struct {
	ObservedAt time.Time
	Key        string
	Value      []byte
	Cas        uint64
	Exists     bool
}

// WriteOptions controls CAS preconditions, TTL expiry, and CAS retry bounds.
type WriteOptions struct {
	Cas           uint64
	TTL           time.Duration
	MaxCASRetries int
	casSet        bool
}

// WriteOption configures a single write or delete operation.
type WriteOption func(*WriteOptions)

// WithCAS guards Set, Delete, or Update with a non-zero expected CAS precondition.
// Passing WithCAS(0) or passing WithCAS to Create returns ErrInvalidOption.
func WithCAS(cas uint64) WriteOption {
	return func(o *WriteOptions) {
		o.Cas = cas
		o.casSet = true
	}
}

// WithTTL sets a positive document expiration duration (0 means no expiry).
// Note: omitting WithTTL on Set or Update clears any previous document TTL.
// Passing WithTTL to Delete returns ErrInvalidOption.
func WithTTL(ttl time.Duration) WriteOption {
	return func(o *WriteOptions) {
		o.TTL = ttl
	}
}

// WithMaxCASRetries overrides the CAS retry limit used by Update.
func WithMaxCASRetries(n int) WriteOption {
	return func(o *WriteOptions) {
		o.MaxCASRetries = n
	}
}

// ResolveWriteOptions applies WriteOption functions and validates their bounds.
func ResolveWriteOptions(opts []WriteOption) (WriteOptions, error) {
	cfg := WriteOptions{
		MaxCASRetries: DefaultMaxCASRetries,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&cfg)
		}
	}
	if cfg.casSet && cfg.Cas == 0 {
		return WriteOptions{}, fmt.Errorf("%w: cas must be non-zero when WithCAS is specified", ErrInvalidOption)
	}
	if cfg.TTL < 0 {
		return WriteOptions{}, fmt.Errorf("%w: ttl must be non-negative, got %s", ErrInvalidOption, cfg.TTL)
	}
	if cfg.MaxCASRetries <= 0 {
		return WriteOptions{}, fmt.Errorf("%w: maxCASRetries must be positive, got %d", ErrInvalidOption, cfg.MaxCASRetries)
	}
	return cfg, nil
}

// WatchOptions controls key watch polling cadence and initial emission.
type WatchOptions struct {
	PollInterval time.Duration
	EmitInitial  bool
}

// WatchOption configures Watch behavior.
type WatchOption func(*WatchOptions)

// WithPollInterval overrides the KV watch polling interval.
func WithPollInterval(d time.Duration) WatchOption {
	return func(o *WatchOptions) {
		o.PollInterval = d
	}
}

// WithEmitInitial causes Watch to emit the current key state immediately upon subscription.
func WithEmitInitial(v bool) WatchOption {
	return func(o *WatchOptions) {
		o.EmitInitial = v
	}
}

// ResolveWatchOptions applies WatchOption functions using defaultInterval as fallback.
func ResolveWatchOptions(defaultInterval time.Duration, opts []WatchOption) (WatchOptions, error) {
	if defaultInterval <= 0 {
		defaultInterval = time.Second
	}
	cfg := WatchOptions{
		PollInterval: defaultInterval,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&cfg)
		}
	}
	if cfg.PollInterval < 0 {
		return WatchOptions{}, fmt.Errorf("%w: pollInterval must be non-negative, got %s", ErrInvalidOption, cfg.PollInterval)
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = defaultInterval
	}
	if cfg.PollInterval < minWatchPollInterval {
		cfg.PollInterval = minWatchPollInterval
	}
	return cfg, nil
}

// WatchEvent notifies callers when a watched key is created, modified, or deleted.
type WatchEvent struct {
	Err     error
	Entry   Entry
	Deleted bool
}

// Watcher delivers WatchEvents until closed or until the underlying Storage/Dcp closes.
type Watcher interface {
	Events() <-chan WatchEvent
	Close()
}

// UpdateFunc transforms a read Entry inside Storage.Update.
// Returning write=false aborts the write without error and returns the current Entry.
type UpdateFunc func(cur *Entry) (next []byte, write bool, err error)

// Storage provides namespaced, CAS-guarded KV state persistence and key watching
// for connectors built on go-dcp.
type Storage interface {
	Namespace(namespace string) (Storage, error)
	Get(ctx context.Context, key string) (*Entry, error)
	Create(ctx context.Context, key string, value []byte, opts ...WriteOption) (uint64, error)
	Set(ctx context.Context, key string, value []byte, opts ...WriteOption) (uint64, error)
	Update(ctx context.Context, key string, fn UpdateFunc, opts ...WriteOption) (*Entry, error)
	Delete(ctx context.Context, key string, opts ...WriteOption) error
	Watch(ctx context.Context, key string, opts ...WatchOption) (Watcher, error)
}

// Closer is optionally implemented by Storage instances managing background watchers.
type Closer interface {
	Close()
}

// Provider is implemented by go-dcp instances exposing connector Storage.
type Provider interface {
	GetStorage() Storage
}

// From extracts Storage from any object implementing Provider (such as dcp.Dcp).
func From(p any) (Storage, bool) {
	if p == nil {
		return nil, false
	}
	prov, ok := p.(Provider)
	if !ok {
		return nil, false
	}
	st := prov.GetStorage()
	return st, st != nil
}

// OperationStats stores Prometheus-friendly counters and total seconds for one storage op.
type OperationStats struct {
	SuccessTotal    uint64
	ErrorTotal      uint64
	DurationSeconds float64
}

// MetricsSnapshot is an immutable snapshot of internal storage metrics.
type MetricsSnapshot struct {
	Ops            map[string]OperationStats
	ActiveWatchers int64
}

// MetricProvider is optionally implemented by Storage backends for Prometheus export.
type MetricProvider interface {
	SnapshotMetrics() MetricsSnapshot
}

func isValidSegmentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') ||
		(c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') ||
		c == '.' || c == '_' || c == '-'
}

func validateSegment(seg string, sentinel error, kind string) error {
	if seg == "" {
		return fmt.Errorf("%w: %s segment cannot be empty", sentinel, kind)
	}
	if seg == "." || seg == ".." {
		return fmt.Errorf("%w: %s cannot contain dot segment %q", sentinel, kind, seg)
	}
	for i := range len(seg) {
		if !isValidSegmentChar(seg[i]) {
			return fmt.Errorf("%w: %s %q contains invalid character %q", sentinel, kind, seg, seg[i])
		}
	}
	return nil
}

// ValidateNamespace verifies a single connector storage namespace segment.
// Single segments allow [A-Za-z0-9._-] (disallowing ".", "..", "/", and ":").
func ValidateNamespace(ns string) error {
	return validateSegment(ns, ErrInvalidNamespace, "namespace")
}

// ValidateNamespacePath verifies a slash-delimited nested namespace path.
func ValidateNamespacePath(nsPath string) error {
	if nsPath == "" {
		return nil
	}
	for seg := range strings.SplitSeq(nsPath, "/") {
		if err := ValidateNamespace(seg); err != nil {
			return err
		}
	}
	return nil
}

// ValidateKey verifies a connector state key. Keys may use "/" to form non-empty
// logical segments and disallow leading/trailing "/", "//", ".", "..", ":", and whitespace.
func ValidateKey(key string) error {
	if key == "" {
		return fmt.Errorf("%w: key cannot be empty", ErrInvalidKey)
	}
	for seg := range strings.SplitSeq(key, "/") {
		if err := validateSegment(seg, ErrInvalidKey, "key"); err != nil {
			return err
		}
	}
	return nil
}

func encodeGroupSegment(groupName string) (string, error) {
	if !utf8.ValidString(groupName) {
		return "", fmt.Errorf("%w: group name must be valid UTF-8", ErrInvalidKey)
	}
	if strings.IndexFunc(groupName, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) != -1 {
		return "", fmt.Errorf("%w: group name %q contains whitespace or control characters", ErrInvalidKey, groupName)
	}
	if groupName == "" {
		return "_", nil
	}
	// Prefix non-empty group names with "g." and percent-encode '%' and ':' so
	// the group segment is 100% injective and can never collide with "_" or
	// go-dcp's checkpoint/reset/membership key segments.
	var b strings.Builder
	b.Grow(len(groupName) + 2)
	b.WriteString("g.")
	for i := range len(groupName) {
		switch groupName[i] {
		case '%':
			b.WriteString("%25")
		case ':':
			b.WriteString("%3A")
		default:
			b.WriteByte(groupName[i])
		}
	}
	return b.String(), nil
}

// BuildFullKey builds an unambiguous Couchbase KV document key under helpers.Prefix:
// _connector:cbgo:_state:<encodedGroup>:<n.namespacePath-or-_>:<key>.
// Every produced key matches helpers.HasMetadataPrefix and cannot collide across
// group names, root vs "_" namespaces, nested namespaces, or go-dcp's checkpoint,
// reset, and membership documents.
func BuildFullKey(groupName, namespace, key string) ([]byte, error) {
	if err := ValidateKey(key); err != nil {
		return nil, err
	}
	if err := ValidateNamespacePath(namespace); err != nil {
		return nil, err
	}
	encodedGroup, err := encodeGroupSegment(groupName)
	if err != nil {
		return nil, err
	}

	nsSegment := "_"
	if namespace != "" {
		nsSegment = "n." + namespace
	}

	var b strings.Builder
	b.Grow(len(helpers.Prefix) + len(StateKeySegment) + len(encodedGroup) + len(nsSegment) + len(key) + 3)
	b.WriteString(helpers.Prefix)
	b.WriteString(StateKeySegment)
	b.WriteByte(':')
	b.WriteString(encodedGroup)
	b.WriteByte(':')
	b.WriteString(nsSegment)
	b.WriteByte(':')
	b.WriteString(key)

	full := b.String()
	if len(full) > MaxCouchbaseKeyBytes {
		return nil, fmt.Errorf("%w: full key length %d exceeds Couchbase %d-byte limit", ErrInvalidKey, len(full), MaxCouchbaseKeyBytes)
	}
	return []byte(full), nil
}

// JitterDuration applies +/-20% jitter to base using crypto/rand so multi-pod
// polling/retry loops do not synchronize in lockstep.
func JitterDuration(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	spread := base / 5
	if spread <= 0 {
		return base
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(spread)*2+1))
	if err != nil {
		return base
	}
	delta := time.Duration(n.Int64())
	low := base - spread
	if delta > math.MaxInt64-low {
		return math.MaxInt64
	}
	return low + delta
}
