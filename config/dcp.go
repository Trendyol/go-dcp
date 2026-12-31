package config

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/netip"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/couchbase/gocbcore/v10"
)

const (
	DefaultScopeName                                = "_default"
	DefaultCollectionName                           = "_default"
	WildcardScopeName                               = "*"
	WildcardCollectionName                          = "*"
	FileMetadataFileNameConfig                      = "fileName"
	MetadataTypeCouchbase                           = "couchbase"
	MetadataTypeFile                                = "file"
	MetadataTypeNoop                                = "noop"
	MembershipTypeCouchbase                         = "couchbase"
	CouchbaseMetadataHostsConfig                    = "hosts"
	CouchbaseMetadataUsernameConfig                 = "username"
	CouchbaseMetadataPasswordConfig                 = "password"
	CouchbaseMetadataBucketConfig                   = "bucket"
	CouchbaseMetadataScopeConfig                    = "scope"
	CouchbaseMetadataCollectionConfig               = "collection"
	CouchbaseMetadataMaxQueueSizeConfig             = "maxQueueSize"
	CouchbaseMetadataConnectionBufferSizeConfig     = "connectionBufferSize"
	CouchbaseMetadataConnectionTimeoutConfig        = "connectionTimeout"
	CouchbaseMetadataSecureConnectionConfig         = "secureConnection"
	CouchbaseMetadataRootCAPathConfig               = "rootCAPath"
	CouchbaseMetadataMaxConcurrencyConfig           = "maxConcurrency"
	CheckpointTypeAuto                              = "auto"
	CheckpointAutoResetEarliest                     = "earliest"
	CheckpointAutoResetLatest                       = "latest"
	CheckpointAutoResetTimestamp                    = "timestamp"
	CheckpointAutoResetOffsets                      = "offsets"
	CouchbaseMembershipExpirySecondsConfig          = "expirySeconds"
	CouchbaseMembershipHeartbeatIntervalConfig      = "heartbeatInterval"
	CouchbaseMembershipHeartbeatToleranceConfig     = "heartbeatToleranceDuration"
	CouchbaseMembershipMonitorIntervalConfig        = "monitorInterval"
	CouchbaseMembershipWatchIntervalConfig          = "watchInterval"
	CouchbaseMembershipTimeoutConfig                = "timeout"
	KubernetesLeaderElectorLeaseLockNameConfig      = "leaseLockName"
	KubernetesLeaderElectorLeaseLockNamespaceConfig = "leaseLockNamespace"
	KubernetesLeaderElectorLeaseDurationConfig      = "leaseDuration"
	KubernetesLeaderElectorRenewDeadlineConfig      = "renewDeadline"
	KubernetesLeaderElectorRetryPeriodConfig        = "retryPeriod"
	DcpPriorityLow                                  = "low"
	DcpPriorityMedium                               = "medium"
	DcpPriorityHigh                                 = "high"
	VBucketAssignmentRange                          = "range"
	VBucketAssignmentConsistent                     = "consistent"
	StorageTargetAuto                               = "auto"
	StorageTargetMetadata                           = "metadata"
	StorageTargetSource                             = "source"
	DefaultStorageWatchInterval                     = time.Second
	DefaultStorageMaxValueSizeBytes                 = 64 * 1024
	DefaultStorageMaxWatchers                       = 32
	MaxStorageValueSizeBytes                        = 1024 * 1024
	MaxStorageWatchersLimit                         = 256
)

type DcpMode string

const (
	DcpModeInfinite DcpMode = "infinite"
	DcpModeFinite   DcpMode = "finite"
)

type DCPGroupMembership struct {
	Config             map[string]string `yaml:"config"`
	Type               string            `yaml:"type"`
	AssignmentStrategy string            `yaml:"assignmentStrategy"`
	MemberNumber       int               `yaml:"memberNumber"`
	TotalMembers       int               `yaml:"totalMembers"`
	RebalanceDelay     time.Duration     `yaml:"rebalanceDelay"`
}

type DCPGroup struct {
	Name       string             `yaml:"name"`
	Membership DCPGroupMembership `yaml:"membership"`
}

type DCPListener struct {
	SkipUntil *time.Time `yaml:"skipUntil"`
}

type ExternalDcpConfig struct {
	Priority             string `yaml:"priority"`
	DisableChangeStreams bool   `yaml:"disableChangeStreams"`
	IncludeXattrs        bool   `yaml:"includeXattrs"`
	DisableCompression   bool   `yaml:"disableCompression"`
	EnableOSOBackfill    bool   `yaml:"enableOSOBackfill"`
	NoValue              bool   `yaml:"noValue"`
}

type DCPPrefetch struct {
	BufferSize any  `yaml:"bufferSize"`
	Workers    int  `yaml:"workers"`
	Enabled    bool `yaml:"enabled"`
}

type DCPBatchParallel struct {
	Enabled bool `yaml:"enabled"`
	Workers int  `yaml:"workers"`
}

type DCPBatch struct {
	Parallel DCPBatchParallel `yaml:"parallel"`
}

type ExternalDcp struct {
	Batch                DCPBatch          `yaml:"batch"`
	BufferSize           any               `yaml:"bufferSize"`
	ConnectionBufferSize any               `yaml:"connectionBufferSize"`
	Prefetch             DCPPrefetch       `yaml:"prefetch"`
	Listener             DCPListener       `yaml:"listener"`
	Config               ExternalDcpConfig `yaml:"config"`
	Mode                 DcpMode           `yaml:"mode"`
	EndTime              *time.Time        `yaml:"endTime"`
	Group                DCPGroup          `yaml:"group"`
	MaxQueueSize         int               `yaml:"maxQueueSize"`
	ConnectionTimeout    time.Duration     `yaml:"connectionTimeout"`
}

type API struct {
	BindAddress string `yaml:"bindAddress"`
	AuthToken   string `yaml:"authToken"`
	Disabled    bool   `yaml:"disabled"`
	Port        int    `yaml:"port"`
}

type Metric struct {
	Path   string            `yaml:"path"`
	Labels map[string]string `yaml:"labels"`
}

type LeaderElection struct {
	Config  map[string]string `yaml:"config"`
	Type    string            `yaml:"type"`
	RPC     RPC               `yaml:"rpc"`
	Enabled bool              `yaml:"enabled"`
}

type RPCTLS struct {
	CertPath           string `yaml:"certPath"`
	KeyPath            string `yaml:"keyPath"`
	CAPath             string `yaml:"caPath"`
	ServerName         string `yaml:"serverName"`
	Enabled            bool   `yaml:"enabled"`
	ClientAuth         bool   `yaml:"clientAuth"`
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify"`
}

type RPC struct {
	TLS  RPCTLS `yaml:"tls"`
	Port int    `yaml:"port"`
}

type CheckpointOffset struct {
	VbUUID     uint64 `yaml:"vbUUID"`
	SeqNo      uint64 `yaml:"seqNo"`
	StartSeqNo uint64 `yaml:"startSeqNo"`
	EndSeqNo   uint64 `yaml:"endSeqNo"`
}

type Checkpoint struct {
	Type                        string                      `yaml:"type"`
	AutoReset                   string                      `yaml:"autoReset"`
	StartTime                   *time.Time                  `yaml:"startTime"`
	InitialOffsets              map[uint16]CheckpointOffset `yaml:"initialOffsets"`
	Interval                    time.Duration               `yaml:"interval"`
	Timeout                     time.Duration               `yaml:"timeout"`
	RollbackToZeroWhenCorrupted bool                        `yaml:"rollbackToZeroWhenCorrupted"`
}

type HealthCheck struct {
	Disabled  bool          `yaml:"disabled"`
	Interval  time.Duration `yaml:"interval"`
	Timeout   time.Duration `yaml:"timeout"`
	MaxAckAge time.Duration `yaml:"maxAckAge"`
}

// ScopeFilter describes a scope and its subscribed collections for multi-scope
// DCP subscriptions (config.Dcp.Scopes). Collections may be explicit collection
// names or ["*"] to subscribe to all collections in the scope.
type ScopeFilter struct {
	Name        string   `yaml:"name"`
	Collections []string `yaml:"collections"`
}

type RollbackMitigation struct {
	Disabled            bool          `yaml:"disabled"`
	Interval            time.Duration `yaml:"interval"`
	ConfigWatchInterval time.Duration `yaml:"configWatchInterval"`
}

type Metadata struct {
	Config   map[string]string `yaml:"config"`
	Type     string            `yaml:"type"`
	ReadOnly bool              `yaml:"readOnly"`
}

// Storage configures the internal KV state store exposed to connectors via dcp.GetStorage.
// It always reuses an existing Couchbase KV connection (metaAgent or source agent).
type Storage struct {
	Target               string        `yaml:"target"`
	Scope                string        `yaml:"scope"`
	Collection           string        `yaml:"collection"`
	DefaultWatchInterval time.Duration `yaml:"defaultWatchInterval"`
	MaxValueSizeBytes    int           `yaml:"maxValueSizeBytes"`
	MaxWatchers          int           `yaml:"maxWatchers"`
	Disabled             bool          `yaml:"disabled"`
	ReadOnly             bool          `yaml:"readOnly"`
}

type Logging struct {
	Level string `yaml:"level"`
}

type Dcp struct {
	ConnectionBufferSize      any                `yaml:"connectionBufferSize"`
	Metric                    Metric             `yaml:"metric"`
	BucketName                string             `yaml:"bucketName"`
	RootCAPath                string             `yaml:"rootCAPath"`
	Username                  string             `yaml:"username"`
	Logging                   Logging            `yaml:"logging"`
	ScopeName                 string             `yaml:"scopeName"`
	Password                  string             `yaml:"password"`
	Metadata                  Metadata           `yaml:"metadata"`
	Storage                   Storage            `yaml:"storage"`
	Hosts                     []string           `yaml:"hosts"`
	CollectionNames           []string           `yaml:"collectionNames"`
	Scopes                    []ScopeFilter      `yaml:"scopes"`
	Checkpoint                Checkpoint         `yaml:"checkpoint"`
	LeaderElection            LeaderElection     `yaml:"leaderElection"`
	Dcp                       ExternalDcp        `yaml:"dcp"`
	HealthCheck               HealthCheck        `yaml:"healthCheck"`
	RollbackMitigation        RollbackMitigation `yaml:"rollbackMitigation"`
	API                       API                `yaml:"api"`
	MaxQueueSize              int                `yaml:"maxQueueSize"`
	ConnectionTimeout         time.Duration      `yaml:"connectionTimeout"`
	MaxIdemponentCallAttempts int                `yaml:"maxIdemponentCallAttempts"`
	SecureConnection          bool               `yaml:"secureConnection"`
	Debug                     bool               `yaml:"debug"`
}

// Clone returns a deep copy of Dcp so caller mutations cannot race with or corrupt
// an active DCP instance's configuration.
func (c *Dcp) Clone() *Dcp {
	if c == nil {
		return nil
	}
	cp := *c
	cp.Hosts = slices.Clone(c.Hosts)
	cp.CollectionNames = slices.Clone(c.CollectionNames)
	if c.Scopes != nil {
		cp.Scopes = make([]ScopeFilter, len(c.Scopes))
		for i, sf := range c.Scopes {
			cp.Scopes[i] = ScopeFilter{
				Name:        sf.Name,
				Collections: slices.Clone(sf.Collections),
			}
		}
	}
	cp.Metric.Labels = maps.Clone(c.Metric.Labels)
	cp.Metadata.Config = maps.Clone(c.Metadata.Config)
	cp.Dcp.Group.Membership.Config = maps.Clone(c.Dcp.Group.Membership.Config)
	cp.LeaderElection.Config = maps.Clone(c.LeaderElection.Config)
	cp.Checkpoint.InitialOffsets = maps.Clone(c.Checkpoint.InitialOffsets)
	if c.Checkpoint.StartTime != nil {
		t := *c.Checkpoint.StartTime
		cp.Checkpoint.StartTime = &t
	}
	if c.Dcp.EndTime != nil {
		t := *c.Dcp.EndTime
		cp.Dcp.EndTime = &t
	}
	if c.Dcp.Listener.SkipUntil != nil {
		t := *c.Dcp.Listener.SkipUntil
		cp.Dcp.Listener.SkipUntil = &t
	}
	return &cp
}

// IsSensitiveKey reports whether a configuration or query parameter key name
// likely carries a secret value that must be redacted in logs.
func IsSensitiveKey(key string) bool {
	lower := strings.ToLower(key)
	for _, needle := range []string{
		"password", "passwd", "pwd", "passphrase", "secret", "token", "authtoken",
		"apikey", "api_key", "api-key", "credential", "private_key", "privatekey", "private-key", "auth",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

const maxURLSanitizeDepth = 4

func isValidURLScheme(s string) bool {
	if s == "" {
		return false
	}
	if strings.EqualFold(s, "ns_server") {
		return true
	}
	for i := range len(s) {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if i == 0 {
			if !isAlpha {
				return false
			}
			continue
		}
		isDigit := c >= '0' && c <= '9'
		if !isAlpha && !isDigit && c != '+' && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func splitURLScheme(raw string) (scheme, rest string) {
	if idx := strings.Index(raw, "://"); idx > 0 && isValidURLScheme(raw[:idx]) {
		return raw[:idx+3], raw[idx+3:]
	}
	if strings.HasPrefix(raw, "//") {
		return "//", raw[2:]
	}
	return "", raw
}

func hasValidURLScheme(raw string) bool {
	idx := strings.Index(raw, "://")
	return idx > 0 && isValidURLScheme(raw[:idx])
}

func hasEmbeddedURLPrefix(raw string) bool {
	return hasValidURLScheme(raw) || (strings.HasPrefix(raw, "//") && len(raw) > 2 && raw[2] != '/')
}

func isSchemeBodyChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') || c == '+' || c == '-' || c == '.' || c == '_'
}

func isInlineURLBoundary(c byte) bool {
	switch c {
	case '=', ',', '"', '\'', '{', '[', '(', '<', ':', ';', ' ', '\t', '\n', '\r':
		return true
	default:
		return false
	}
}

func findInlineURLStart(s string, from int) int {
	best := -1
	for i := from; i < len(s); {
		rel := strings.Index(s[i:], "://")
		if rel == -1 {
			break
		}
		pos := i + rel
		start := pos
		for start > from && isSchemeBodyChar(s[start-1]) {
			start--
		}
		if start < pos && (start == 0 || isInlineURLBoundary(s[start-1])) && isValidURLScheme(s[start:pos]) {
			best = start
			break
		}
		i = pos + 3
	}
	limit := len(s)
	if best != -1 {
		limit = best
	}
	for i := from; i+2 < limit; {
		rel := strings.Index(s[i:limit], "//")
		if rel == -1 {
			break
		}
		pos := i + rel
		if pos+2 < len(s) && s[pos+2] != '/' &&
			(pos == 0 || (s[pos-1] != ':' && isInlineURLBoundary(s[pos-1]))) {
			return pos
		}
		i = pos + 2
	}
	return best
}

func findInlineURLEnd(s string, start int) int {
	inBracket := false
	for i := start; i < len(s); i++ {
		switch s[i] {
		case '[':
			inBracket = true
		case ']':
			if inBracket {
				inBracket = false
				continue
			}
			return i
		case '"', '\'', ' ', '\t', '\n', '\r', '}', ')', '<', '>':
			return i
		case ',':
			if hasEmbeddedURLPrefix(strings.TrimSpace(s[i+1:])) {
				return i
			}
		}
	}
	return len(s)
}

func sanitizeInlineURLs(val string, depth int) string {
	if depth >= maxURLSanitizeDepth {
		return val
	}
	var b strings.Builder
	changed := false
	cursor := 0
	for cursor < len(val) {
		start := findInlineURLStart(val, cursor)
		if start == -1 {
			break
		}
		end := findInlineURLEnd(val, start)
		tok := val[start:end]
		san := tok
		if strings.ContainsAny(tok, "@?#") {
			san = sanitizeURLCredentialsDepth(tok, depth+1)
		}
		if san != tok && !changed {
			b.Grow(len(val))
			b.WriteString(val[:start])
			changed = true
		} else if changed {
			b.WriteString(val[cursor:start])
		}
		if changed {
			b.WriteString(san)
		}
		cursor = end
	}
	if !changed {
		return val
	}
	b.WriteString(val[cursor:])
	return b.String()
}

func isSensitiveQueryKey(key string) bool {
	if IsSensitiveKey(key) {
		return true
	}
	cur := key
	for range 2 {
		if !strings.Contains(cur, "%") {
			break
		}
		dec, err := url.QueryUnescape(cur)
		if err != nil || dec == cur {
			break
		}
		if IsSensitiveKey(dec) {
			return true
		}
		cur = dec
	}
	return false
}

func sanitizeQueryValue(val string, depth int) string {
	if depth >= maxURLSanitizeDepth || val == "" {
		return val
	}
	if hasEmbeddedURLPrefix(val) {
		if end := findInlineURLEnd(val, 0); end < len(val) {
			return sanitizeInlineURLs(val, depth)
		}
		if strings.ContainsAny(val, "@?#") {
			return sanitizeURLCredentialsDepth(val, depth+1)
		}
	}
	if subQ := strings.IndexByte(val, '?'); subQ != -1 {
		left := sanitizeQueryValue(val[:subQ], depth+1)
		right := redactURLTail(val[subQ+1:], depth+1)
		if left != val[:subQ] || right != val[subQ+1:] {
			return left + "?" + right
		}
		return val
	}
	if sanInline := sanitizeInlineURLs(val, depth); sanInline != val {
		return sanInline
	}
	if strings.Contains(val, "%") {
		if dec, err := url.QueryUnescape(val); err == nil && dec != val {
			sanDec := sanitizeDecodedQueryValue(dec, depth+1)
			if sanDec != dec {
				return url.QueryEscape(sanDec)
			}
		}
	}
	return val
}

func sanitizeDecodedQueryValue(dec string, depth int) string {
	if san := sanitizeQueryValue(dec, depth); san != dec {
		return san
	}
	if strings.ContainsAny(dec, "&;#") {
		return redactURLTail(dec, depth)
	}
	return dec
}

func sanitizeQueryPart(part string, depth int) string {
	if hasEmbeddedURLPrefix(part) {
		return sanitizeQueryValue(part, depth)
	}
	k, v, hasEq := strings.Cut(part, "=")
	if !hasEq {
		return sanitizeQueryValue(part, depth)
	}
	if isSensitiveQueryKey(k) {
		return k + "=*****"
	}
	sanV := sanitizeQueryValue(v, depth)
	if sanV == v {
		return part
	}
	return k + "=" + sanV
}

func redactQueryString(query string, depth int) string {
	if query == "" {
		return ""
	}
	var b strings.Builder
	changed := false
	start := 0
	for start <= len(query) {
		rel := strings.IndexAny(query[start:], "&;")
		end := len(query)
		if rel != -1 {
			end = start + rel
		}
		part := query[start:end]
		sanPart := sanitizeQueryPart(part, depth)
		if sanPart != part && !changed {
			b.Grow(len(query))
			b.WriteString(query[:start])
			changed = true
		}
		if changed {
			b.WriteString(sanPart)
			if end < len(query) {
				b.WriteByte(query[end])
			}
		}
		if rel == -1 {
			break
		}
		start = end + 1
	}
	if !changed {
		return query
	}
	return b.String()
}

func redactFragmentSegment(seg string, depth int) string {
	if seg == "" {
		return ""
	}
	if q := strings.IndexByte(seg, '?'); q != -1 {
		left := redactQueryString(seg[:q], depth)
		right := redactQueryString(seg[q+1:], depth)
		if left == seg[:q] && right == seg[q+1:] {
			return seg
		}
		return left + "?" + right
	}
	return redactQueryString(seg, depth)
}

func redactFragment(frag string, depth int) string {
	if frag == "" {
		return ""
	}
	if !strings.Contains(frag, "#") {
		return redactFragmentSegment(frag, depth)
	}
	parts := strings.Split(frag, "#")
	changed := false
	for i, p := range parts {
		if san := redactFragmentSegment(p, depth); san != p {
			parts[i] = san
			changed = true
		}
	}
	if !changed {
		return frag
	}
	return strings.Join(parts, "#")
}

func redactURLTail(tail string, depth int) string {
	query, frag, hasFrag := strings.Cut(tail, "#")
	sanQ := redactQueryString(query, depth)
	if !hasFrag {
		return sanQ
	}
	sanF := redactFragment(frag, depth)
	if sanQ == query && sanF == frag {
		return tail
	}
	return sanQ + "#" + sanF
}

func sanitizePathAndTail(s string, depth int) string {
	qIdx := strings.IndexByte(s, '?')
	hIdx := strings.IndexByte(s, '#')
	if hIdx != -1 && (qIdx == -1 || hIdx < qIdx) {
		sanF := redactFragment(s[hIdx+1:], depth)
		if sanF == s[hIdx+1:] {
			return s
		}
		return s[:hIdx+1] + sanF
	}
	if qIdx != -1 {
		sanT := redactURLTail(s[qIdx+1:], depth)
		if sanT == s[qIdx+1:] {
			return s
		}
		return s[:qIdx+1] + sanT
	}
	return s
}

func parseValidPort(raw string) bool {
	if raw == "" || len(raw) > 5 || raw[0] == '0' {
		return false
	}
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	p, err := strconv.Atoi(raw)
	return err == nil && p >= 1 && p <= 65535
}

func isValidIPv6Zone(zone string) bool {
	if zone == "" {
		return false
	}
	for i := range len(zone) {
		c := zone[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if !isAlpha && !isDigit && c != '-' && c != '_' {
			return false
		}
	}
	return true
}

func isValidHostLabel(label string) bool {
	if label == "" || label[0] == '-' || label[len(label)-1] == '-' {
		return false
	}
	hasAlnum := false
	for _, r := range label {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			hasAlnum = true
			continue
		}
		if r != '-' && r != '_' {
			return false
		}
	}
	return hasAlnum
}

func isValidHostToken(s string) bool {
	if s == "" {
		return false
	}
	trimmed := strings.TrimSuffix(s, ".")
	if trimmed == "" {
		return false
	}
	for label := range strings.SplitSeq(trimmed, ".") {
		if !isValidHostLabel(label) {
			return false
		}
	}
	return true
}

func isValidBracketedIPv6Host(hostPart string) (valid, hasPort, hasEmptyPort bool) {
	endBracket := strings.IndexByte(hostPart, ']')
	if endBracket <= 1 {
		return false, false, false
	}
	addrPart, zone, hasZone := strings.Cut(hostPart[1:endBracket], "%")
	if hasZone {
		if len(zone) > 2 && zone[0] == '2' && zone[1] == '5' {
			zone = zone[2:]
		}
		if !isValidIPv6Zone(zone) {
			return false, false, false
		}
	}
	if addr, err := netip.ParseAddr(addrPart); err != nil || !addr.Is6() {
		return false, false, false
	}
	if endBracket == len(hostPart)-1 {
		return true, false, false
	}
	if hostPart[endBracket+1] != ':' {
		return false, false, false
	}
	port := hostPart[endBracket+2:]
	if port == "" {
		return true, false, true
	}
	return parseValidPort(port), true, false
}

func parseHostList(raw string) (valid, anyPort, anyEmptyPort bool) {
	if raw == "" {
		return false, false, false
	}
	for item := range strings.SplitSeq(raw, ",") {
		if item == "" {
			return false, false, false
		}
		if strings.HasPrefix(item, "[") {
			ok, hasPort, emptyPort := isValidBracketedIPv6Host(item)
			if !ok {
				return false, false, false
			}
			anyPort = anyPort || hasPort
			anyEmptyPort = anyEmptyPort || emptyPort
			continue
		}
		host, port, hasColon := strings.Cut(item, ":")
		if !isValidHostToken(host) {
			return false, false, false
		}
		if hasColon {
			if port == "" {
				anyEmptyPort = true
				continue
			}
			if !parseValidPort(port) {
				return false, false, false
			}
			anyPort = true
		}
	}
	return true, anyPort, anyEmptyPort
}

func parseAuthorityPrefix(beforeSep string) (valid, hasAt, hasSlash, hasPort bool) {
	if beforeSep == "" || strings.Contains(beforeSep, "#") {
		return false, false, false, false
	}
	if lastAt := strings.LastIndexByte(beforeSep, '@'); lastAt != -1 {
		hasAt = true
		beforeSep = beforeSep[lastAt+1:]
	}
	hostPart, _, slash := strings.Cut(beforeSep, "/")
	ok, port, emptyPort := parseHostList(hostPart)
	if !ok || (emptyPort && !slash) {
		return false, false, false, false
	}
	return true, hasAt, slash, port
}

func lastQueryParam(segment string) string {
	if sep := strings.LastIndexAny(segment, "&;"); sep != -1 {
		return segment[sep+1:]
	}
	return segment
}

func lastParamIsSensitive(segment string) bool {
	if h := strings.LastIndexByte(segment, '#'); h != -1 {
		segment = segment[h+1:]
	}
	last := lastQueryParam(segment)
	if hasEmbeddedURLPrefix(last) {
		return false
	}
	key, val, hasEq := strings.Cut(last, "=")
	if !hasEq || key == "" {
		return false
	}
	if q := strings.LastIndexByte(key, '?'); q != -1 {
		key = key[q+1:]
		return key != "" && isSensitiveQueryKey(key)
	}
	if isSensitiveQueryKey(key) {
		return true
	}
	if q := strings.LastIndexByte(val, '?'); q != -1 {
		subKey, _, subEq := strings.Cut(lastQueryParam(val[q+1:]), "=")
		return subEq && subKey != "" && isSensitiveQueryKey(subKey)
	}
	return false
}

func hasTrailingEmbeddedScheme(segment string) bool {
	last := lastQueryParam(segment)
	if findInlineURLStart(last, 0) != -1 {
		return true
	}
	key, val, hasEq := strings.Cut(last, "=")
	return hasEq && key != "" && findInlineURLStart(val, 0) != -1
}

func hasAmpParamContinuation(s string) bool {
	if q := strings.IndexByte(s, '?'); q != -1 {
		s = s[:q]
	}
	_, tail, ok := strings.Cut(s, "&")
	if !ok {
		return false
	}
	for seg := range strings.SplitSeq(tail, "&") {
		if strings.IndexByte(seg, '=') > 0 {
			return true
		}
	}
	return false
}

func extractHostSeg(after string) string {
	if sep := strings.IndexAny(after, "/?#"); sep != -1 {
		return after[:sep]
	}
	return after
}

func isFragmentEmbeddedAt(rest string, prefixEnd, hIdx, idx int) bool {
	validPrefix, prefixHasAt, prefixHasSlash, prefixHasPort := parseAuthorityPrefix(rest[:prefixEnd])
	if !validPrefix {
		return false
	}
	fragBeforeAt := rest[hIdx+1 : idx]
	if lastParamIsSensitive(fragBeforeAt) || hasTrailingEmbeddedScheme(fragBeforeAt) {
		return true
	}
	if !prefixHasSlash && !prefixHasAt && prefixHasPort {
		return false
	}
	after := rest[idx+1:]
	hostSeg := extractHostSeg(after)
	validHost, hasPort, _ := parseHostList(hostSeg)
	if !validHost {
		return strings.ContainsAny(hostSeg, "&;") || hasAmpParamContinuation(after)
	}
	if hasPort {
		return false
	}
	key, _, hasEq := strings.Cut(lastQueryParam(fragBeforeAt), "=")
	if (hasEq && key != "" && !strings.Contains(key, "?")) || strings.HasPrefix(fragBeforeAt, "/") {
		ambiguousPrefix := !prefixHasSlash && !prefixHasAt && !strings.Contains(rest[:prefixEnd], ".")
		return !ambiguousPrefix || !strings.Contains(after, "/")
	}
	return !strings.ContainsAny(after, "/?")
}

func isQueryEmbeddedInvalidHost(hostSeg, afterBeforeFrag string, hasLastKey, prefixHasSlash bool) bool {
	if strings.ContainsAny(hostSeg, "&;") || hasAmpParamContinuation(afterBeforeFrag) {
		return true
	}
	// Preserve non-host digest/identifier values like ?image=app@sha256:deadbeef.
	return hasLastKey && prefixHasSlash && hostSeg != "" &&
		!strings.ContainsAny(hostSeg, "=%") && !strings.Contains(afterBeforeFrag, "/")
}

func isQueryEmbeddedAt(rest string, qIdx, idx int) bool {
	beforeQ := rest[:qIdx]
	validPrefix, prefixHasAt, prefixHasSlash, prefixHasPort := parseAuthorityPrefix(beforeQ)
	if !validPrefix {
		return false
	}
	queryBeforeAt := rest[qIdx+1 : idx]
	if lastParamIsSensitive(queryBeforeAt) || hasTrailingEmbeddedScheme(queryBeforeAt) {
		return true
	}
	lastKey, _, lastHasEq := strings.Cut(lastQueryParam(queryBeforeAt), "=")
	hasLastKey := lastHasEq && lastKey != ""
	afterBeforeFrag, _, _ := strings.Cut(rest[idx+1:], "#")
	hostSeg := extractHostSeg(afterBeforeFrag)
	validHost, afterHasPort, _ := parseHostList(hostSeg)
	if !validHost {
		return isQueryEmbeddedInvalidHost(hostSeg, afterBeforeFrag, hasLastKey, prefixHasSlash)
	}
	if !hasLastKey || afterHasPort {
		return false
	}
	if hasAmpParamContinuation(afterBeforeFrag) {
		return true
	}
	if strings.Contains(afterBeforeFrag, "?") {
		return false
	}
	// Fail closed on ambiguous user:digits or single-label token without a path slash
	// or earlier '@' when after contains a '/path' (e.g. admin:1234?a=1@cb.local/b).
	ambiguousPrefix := !prefixHasSlash && !prefixHasAt && (prefixHasPort || !strings.Contains(beforeQ, "."))
	return !ambiguousPrefix || !strings.Contains(afterBeforeFrag, "/")
}

func findAuthorityAtIndex(scheme, rest string) int {
	qIdx := strings.IndexByte(rest, '?')
	hIdx := strings.IndexByte(rest, '#')
	if strings.HasPrefix(rest, "/") {
		if strings.EqualFold(scheme, "file://") {
			return -1
		}
		// Only redact triple-slash config typos (e.g. https:///user:pass@host) when '@'
		// appears before any '?' or '#'; leave path-only URLs with query '@' intact.
		tailIdx := len(rest)
		if qIdx != -1 && qIdx < tailIdx {
			tailIdx = qIdx
		}
		if hIdx != -1 && hIdx < tailIdx {
			tailIdx = hIdx
		}
		return strings.LastIndexByte(rest[:tailIdx], '@')
	}
	for idx := len(rest) - 1; idx >= 0; idx-- {
		if rest[idx] != '@' {
			continue
		}
		if hIdx != -1 && idx > hIdx {
			prefixEnd := hIdx
			if qIdx != -1 && qIdx < hIdx {
				prefixEnd = qIdx
			}
			if isFragmentEmbeddedAt(rest, prefixEnd, hIdx, idx) {
				continue
			}
			return idx
		}
		if qIdx != -1 && idx > qIdx {
			if isQueryEmbeddedAt(rest, qIdx, idx) {
				continue
			}
			return idx
		}
		return idx
	}
	return -1
}

func sanitizeCrossedTail(afterAt string, crossedSensitive bool, depth int) string {
	if crossedSensitive {
		if sep := strings.IndexAny(afterAt, "&;#"); sep != -1 {
			if afterAt[sep] == '#' {
				return "*****#" + redactFragment(afterAt[sep+1:], depth)
			}
			return "*****" + afterAt[sep:sep+1] + redactURLTail(afterAt[sep+1:], depth)
		}
		return "*****"
	}
	firstH := strings.IndexByte(afterAt, '#')
	nextQ := strings.IndexByte(afterAt, '?')
	preTail := afterAt
	tailSuffix := ""
	switch {
	case nextQ != -1 && (firstH == -1 || nextQ < firstH):
		preTail = afterAt[:nextQ]
		tailSuffix = "?" + redactURLTail(afterAt[nextQ+1:], depth)
	case firstH != -1:
		preTail = afterAt[:firstH]
		tailSuffix = "#" + redactFragment(afterAt[firstH+1:], depth)
	}
	// Preserve a real host/path (e.g. auth.example.com/dc=example) while still redacting
	// any trailing &key=val query parameters after the first delimiter.
	if sep := strings.IndexAny(preTail, "&;"); sep != -1 {
		first := preTail[:sep]
		if !startsWithValidHostPath(first) {
			first = sanitizeQueryPart(first, depth)
		}
		return first + preTail[sep:sep+1] + redactQueryString(preTail[sep+1:], depth) + tailSuffix
	}
	if startsWithValidHostPath(preTail) {
		return preTail + tailSuffix
	}
	return redactQueryString(preTail, depth) + tailSuffix
}

func startsWithValidHostPath(seg string) bool {
	host, _, hasSlash := strings.Cut(seg, "/")
	if !hasSlash {
		return false
	}
	ok, _, _ := parseHostList(host)
	return ok
}

func crossedSensitiveParam(rest string, qIdx, hIdx, atIdx int) bool {
	if hIdx != -1 && atIdx > hIdx {
		return lastParamIsSensitive(rest[hIdx+1 : atIdx])
	}
	if qIdx != -1 && atIdx > qIdx {
		return lastParamIsSensitive(rest[qIdx+1 : atIdx])
	}
	return false
}

func sanitizeURLCredentialsDepth(raw string, depth int) string {
	scheme, rest := splitURLScheme(raw)
	qIdx := strings.IndexByte(rest, '?')
	hIdx := strings.IndexByte(rest, '#')
	if atIdx := findAuthorityAtIndex(scheme, rest); atIdx != -1 {
		afterAt := rest[atIdx+1:]
		crossedTail := (qIdx != -1 && atIdx > qIdx) || (hIdx != -1 && atIdx > hIdx)
		if crossedTail {
			afterAt = sanitizeCrossedTail(afterAt, crossedSensitiveParam(rest, qIdx, hIdx, atIdx), depth)
		} else {
			afterAt = sanitizePathAndTail(afterAt, depth)
		}
		return scheme + "*****@" + afterAt
	}
	if sanitized := sanitizePathAndTail(rest, depth); sanitized != rest {
		return scheme + sanitized
	}
	return raw
}

func shouldSplitSchemelessHost(left, right string) bool {
	hostPart := left
	leftHasAt := false
	if at := strings.LastIndexByte(left, '@'); at != -1 {
		leftHasAt = true
		hostPart = left[at+1:]
	}
	hostOnly, _, _ := strings.Cut(hostPart, "/")
	ok, _, emptyPort := parseHostList(hostOnly)
	if !ok || emptyPort {
		return false
	}
	// Avoid splitting schemeless passwords like "admin:1234,b@node1" where left is
	// user:digits without '@' and right's first entry has '@' with no ':' before it.
	if !leftHasAt && strings.Contains(left, ":") {
		nextSeg := right
		if sep := strings.IndexAny(right, ",/?#"); sep != -1 {
			nextSeg = right[:sep]
		}
		if at := strings.IndexByte(nextSeg, '@'); at != -1 && !strings.Contains(nextSeg[:at], ":") {
			return false
		}
	}
	return true
}

// SanitizeHostListString sanitizes a comma-delimited host/connection-string value without
// splitting commas inside passwords, multi-host connection strings, or query strings.
func SanitizeHostListString(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	var out []string
	entryStart := 0
	entryHasScheme := hasValidURLScheme(trimmed)
	inTail := false
	for i := range len(trimmed) {
		switch trimmed[i] {
		case '?', '#':
			inTail = true
		case ',':
			if inTail {
				continue
			}
			left := strings.TrimSpace(trimmed[entryStart:i])
			right := strings.TrimSpace(trimmed[i+1:])
			split := hasValidURLScheme(right) || (!entryHasScheme && shouldSplitSchemelessHost(left, right))
			if split {
				out = append(out, SanitizeURLCredentials(left))
				entryStart = i + 1
				entryHasScheme = hasValidURLScheme(right)
				inTail = false
			}
		}
	}
	out = append(out, SanitizeURLCredentials(strings.TrimSpace(trimmed[entryStart:])))
	return strings.Join(out, ",")
}

// SanitizeURLCredentials redacts userinfo (including passwords containing unencoded
// '/' or '?'), sensitive query/fragment parameters, and embedded URLs from a URL/host string.
func SanitizeURLCredentials(raw string) string {
	return sanitizeURLCredentialsDepth(raw, 0)
}

func redactHostList(hosts []string) []string {
	if hosts == nil {
		return nil
	}
	out := make([]string, len(hosts))
	for i, h := range hosts {
		out[i] = SanitizeURLCredentials(h)
	}
	return out
}

// LogValue implements slog.LogValuer with credentials redacted.
func (c Dcp) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("bucketName", c.BucketName),
		slog.String("username", c.Username),
		slog.String("password", "*****"),
		slog.Any("hosts", redactHostList(c.Hosts)),
		slog.String("group", c.Dcp.Group.Name),
		slog.String("metadataType", c.Metadata.Type),
		slog.String("membershipType", c.Dcp.Group.Membership.Type),
		slog.String("storageTarget", c.Storage.Target),
		slog.Bool("storageDisabled", c.Storage.Disabled),
		slog.Bool("secureConnection", c.SecureConnection),
		slog.Bool("apiAuthEnabled", c.API.AuthToken != ""),
	)
}

// String implements fmt.Stringer with credentials redacted.
func (c Dcp) String() string {
	return fmt.Sprintf(
		"Dcp{bucket=%q, group=%q, username=%q, password=\"*****\", hosts=%q}",
		c.BucketName, c.Dcp.Group.Name, c.Username, redactHostList(c.Hosts),
	)
}

func (c *Dcp) IsCouchbaseMetadata() bool {
	return strings.TrimSpace(c.Metadata.Type) == MetadataTypeCouchbase
}

func (c *Dcp) IsDcpModeFinite() bool {
	return DcpMode(strings.TrimSpace(string(c.Dcp.Mode))) == DcpModeFinite
}

func (c *Dcp) IsFileMetadata() bool {
	return strings.TrimSpace(c.Metadata.Type) == MetadataTypeFile
}

func (c *Dcp) IsNoopMetadata() bool {
	return strings.TrimSpace(c.Metadata.Type) == MetadataTypeNoop
}

func (c *Dcp) IsCouchbaseMembership() bool {
	return strings.TrimSpace(c.Dcp.Group.Membership.Type) == MembershipTypeCouchbase
}

// HasMultiScopes reports whether explicit multi-scope filters are configured via Scopes.
func (c *Dcp) HasMultiScopes() bool {
	return len(c.Scopes) > 0
}

func (c *Dcp) IsAllScopes() bool {
	if len(c.Scopes) > 0 {
		for _, sf := range c.Scopes {
			if sf.Name == WildcardScopeName {
				return true
			}
		}
		return false
	}
	return c.ScopeName == WildcardScopeName
}

func (c *Dcp) IsAllCollections() bool {
	if c.IsAllScopes() {
		return true
	}
	if len(c.Scopes) > 0 {
		return len(c.Scopes) == 1 && slicesContainsWildcard(c.Scopes[0].Collections)
	}
	return slicesContainsWildcard(c.CollectionNames)
}

func slicesContainsWildcard(names []string) bool {
	for _, name := range names {
		if name == WildcardCollectionName {
			return true
		}
	}
	return false
}

const (
	MaxTotalMembers    = 4096
	MaxPrefetchWorkers = 1024
	MaxBatchWorkers    = 1024
)

func (c *Dcp) Validate() error {
	if c.Dcp.Group.Membership.TotalMembers < 1 || c.Dcp.Group.Membership.TotalMembers > MaxTotalMembers {
		return fmt.Errorf("totalMembers must be between 1 and %d, got %d", MaxTotalMembers, c.Dcp.Group.Membership.TotalMembers)
	}
	if c.Dcp.Group.Membership.MemberNumber < 1 ||
		c.Dcp.Group.Membership.MemberNumber > c.Dcp.Group.Membership.TotalMembers {
		return fmt.Errorf(
			"memberNumber (%d) must be between 1 and totalMembers (%d)",
			c.Dcp.Group.Membership.MemberNumber,
			c.Dcp.Group.Membership.TotalMembers,
		)
	}
	if c.API.Port < 0 || c.API.Port > 65535 {
		return fmt.Errorf("api.port must be between 0 and 65535, got %d", c.API.Port)
	}
	if c.LeaderElection.RPC.Port < 0 || c.LeaderElection.RPC.Port > 65535 {
		return fmt.Errorf("leaderElection.rpc.port must be between 0 and 65535, got %d", c.LeaderElection.RPC.Port)
	}
	if err := c.validateRPCTLS(); err != nil {
		return err
	}
	if err := c.validateMembershipAssignment(); err != nil {
		return err
	}
	if err := c.validateSeekAndTimeWindow(); err != nil {
		return err
	}
	if err := c.validateModeAndCheckpoint(); err != nil {
		return err
	}
	if err := c.validateBufferSizes(); err != nil {
		return err
	}
	if err := c.validatePrefetch(); err != nil {
		return err
	}
	if w := c.Dcp.Batch.Parallel.Workers; w < 0 || w > MaxBatchWorkers {
		return fmt.Errorf("dcp.batch.parallel.workers must be between 0 and %d, got %d", MaxBatchWorkers, w)
	}
	if err := c.validateMetadataMembershipAndLeader(); err != nil {
		return err
	}
	if err := c.validateStorage(); err != nil {
		return err
	}
	if strings.IndexFunc(c.API.BindAddress, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) != -1 {
		return fmt.Errorf("api.bindAddress %q contains whitespace or control characters", c.API.BindAddress)
	}
	return c.validateLoggingScopesAndLabels()
}

func canonicalReservedMetricPath(path string) string {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return ""
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	if len(trimmed) > 1 {
		trimmed = strings.TrimRight(trimmed, "/")
		if trimmed == "" {
			return "/"
		}
	}
	return strings.ToLower(trimmed)
}

func hasInvalidMetricPathChars(path string) bool {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return false
	}
	if strings.ContainsAny(trimmed, ":*+?#") {
		return true
	}
	return strings.IndexFunc(trimmed, unicode.IsSpace) != -1
}

func isReservedAPIPath(path string) bool {
	switch path {
	case "/status", "/livez", "/readyz", "/rebalance",
		"/states/offset", "/states/followers", "/states/lag",
		"/checkpoints/reset", "/membership/info", "/debug/pprof":
		return true
	default:
		return strings.HasPrefix(path, "/debug/pprof/")
	}
}

func (c *Dcp) validateMembershipCompatibility(membershipType string) error {
	if membershipType == "kubernetesHa" && !c.LeaderElection.Enabled {
		return errors.New("dcp.group.membership.type \"kubernetesHa\" requires leaderElection.enabled=true")
	}
	if c.LeaderElection.Enabled && membershipType == MembershipTypeCouchbase {
		return errors.New("leaderElection.enabled=true cannot be combined with dcp.group.membership.type \"couchbase\"")
	}
	if membershipType == "dynamic" && c.API.Disabled {
		return errors.New("dcp.group.membership.type \"dynamic\" requires api.disabled=false")
	}
	if !c.API.Disabled && c.LeaderElection.Enabled && c.API.Port > 0 && c.API.Port == c.LeaderElection.RPC.Port {
		return fmt.Errorf("api.port (%d) must not equal leaderElection.rpc.port (%d)", c.API.Port, c.LeaderElection.RPC.Port)
	}
	return nil
}

func (c *Dcp) validateMetadataMembershipAndLeader() error {
	switch strings.TrimSpace(c.Metadata.Type) {
	case "", MetadataTypeCouchbase, MetadataTypeFile, MetadataTypeNoop:
	default:
		return fmt.Errorf(
			"invalid metadata.type %q: must be %q, %q, or %q",
			c.Metadata.Type, MetadataTypeCouchbase, MetadataTypeFile, MetadataTypeNoop,
		)
	}
	if c.IsFileMetadata() {
		if _, err := c.parseFileMetadata(); err != nil {
			return err
		}
	}
	membershipType := strings.TrimSpace(c.Dcp.Group.Membership.Type)
	switch membershipType {
	case "", MembershipTypeCouchbase, "static", "dynamic", "kubernetesStatefulSet", "kubernetesHa":
	default:
		return fmt.Errorf("invalid dcp.group.membership.type %q", c.Dcp.Group.Membership.Type)
	}
	if err := c.validateMembershipCompatibility(membershipType); err != nil {
		return err
	}
	if c.IsCouchbaseMetadata() || c.IsCouchbaseMembership() {
		if _, err := c.parseCouchbaseMetadata(); err != nil {
			return err
		}
	}
	if c.IsCouchbaseMembership() {
		if _, err := c.parseCouchbaseMembership(); err != nil {
			return err
		}
	}
	if c.LeaderElection.Enabled {
		switch strings.TrimSpace(c.LeaderElection.Type) {
		case "", "kubernetes":
			if _, err := c.parseKubernetesLeaderElector(); err != nil {
				return err
			}
		default:
			return fmt.Errorf("invalid leaderElection.type %q: must be \"kubernetes\"", c.LeaderElection.Type)
		}
	}
	return nil
}

func (c *Dcp) validateLoggingScopesAndLabels() error {
	if strings.TrimSpace(c.Logging.Level) != "" {
		if _, err := logger.ParseLevel(c.Logging.Level); err != nil {
			return fmt.Errorf("invalid logging.level %q: %w", c.Logging.Level, err)
		}
	}
	if hasInvalidMetricPathChars(c.Metric.Path) {
		return fmt.Errorf("metric.path %q contains invalid route pattern or whitespace characters", c.Metric.Path)
	}
	if isReservedAPIPath(canonicalReservedMetricPath(c.Metric.Path)) {
		return fmt.Errorf("metric.path %q conflicts with a reserved API route", c.Metric.Path)
	}
	if !utf8.ValidString(c.BucketName) {
		return errors.New("bucketName must be valid UTF-8")
	}
	if !utf8.ValidString(c.Dcp.Group.Name) {
		return errors.New("dcp.group.name must be valid UTF-8")
	}
	if c.HealthCheck.MaxAckAge < 0 {
		return fmt.Errorf("healthCheck.maxAckAge must be non-negative, got %s", c.HealthCheck.MaxAckAge)
	}
	if err := c.validateScopes(); err != nil {
		return err
	}
	for name, val := range c.Metric.Labels {
		if !isValidMetricLabelName(name) {
			return fmt.Errorf("metric.labels contains invalid prometheus label name %q", name)
		}
		if !utf8.ValidString(val) {
			return fmt.Errorf("metric.labels[%q] value must be valid UTF-8", name)
		}
	}
	return nil
}

func validateStorageTargetName(field, val string) error {
	if val == "" {
		return nil
	}
	if !utf8.ValidString(val) {
		return fmt.Errorf("%s must be valid UTF-8", field)
	}
	if val == WildcardScopeName || val == WildcardCollectionName {
		return fmt.Errorf("%s cannot be wildcard %q", field, val)
	}
	if strings.IndexFunc(val, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) != -1 {
		return fmt.Errorf("%s %q contains whitespace or control characters", field, val)
	}
	return nil
}

func (c *Dcp) hasCouchbaseMetadataOrMembership() bool {
	metaType := strings.TrimSpace(c.Metadata.Type)
	memType := strings.TrimSpace(c.Dcp.Group.Membership.Type)
	return metaType == "" || metaType == MetadataTypeCouchbase ||
		memType == "" || memType == MembershipTypeCouchbase
}

func (c *Dcp) validateStorage() error {
	target := strings.ToLower(strings.TrimSpace(c.Storage.Target))
	hasCBBackend := c.hasCouchbaseMetadataOrMembership()

	switch target {
	case "", StorageTargetAuto, StorageTargetSource:
	case StorageTargetMetadata:
		if !c.Storage.Disabled && !hasCBBackend {
			return errors.New("storage.target \"metadata\" requires couchbase metadata or couchbase membership")
		}
	default:
		return fmt.Errorf(
			"invalid storage.target %q: must be %q, %q, or %q",
			c.Storage.Target,
			StorageTargetAuto,
			StorageTargetMetadata,
			StorageTargetSource,
		)
	}
	if c.Storage.DefaultWatchInterval < 0 {
		return fmt.Errorf("storage.defaultWatchInterval must be non-negative, got %s", c.Storage.DefaultWatchInterval)
	}
	if c.Storage.MaxValueSizeBytes < 0 || c.Storage.MaxValueSizeBytes > MaxStorageValueSizeBytes {
		return fmt.Errorf(
			"storage.maxValueSizeBytes must be between 0 and %d, got %d",
			MaxStorageValueSizeBytes,
			c.Storage.MaxValueSizeBytes,
		)
	}
	if c.Storage.MaxWatchers < 0 || c.Storage.MaxWatchers > MaxStorageWatchersLimit {
		return fmt.Errorf(
			"storage.maxWatchers must be between 0 and %d, got %d",
			MaxStorageWatchersLimit,
			c.Storage.MaxWatchers,
		)
	}
	return c.validateStorageScopeAndCollection(target, hasCBBackend)
}

func (c *Dcp) validateStorageScopeAndCollection(target string, hasCBBackend bool) error {
	if err := validateStorageTargetName("storage.scope", c.Storage.Scope); err != nil {
		return err
	}
	if err := validateStorageTargetName("storage.collection", c.Storage.Collection); err != nil {
		return err
	}
	if c.Storage.Disabled {
		return nil
	}
	if c.Storage.Scope != "" && c.Storage.Scope != DefaultScopeName && c.Storage.Collection == "" {
		return errors.New("storage.collection is required when storage.scope is non-default")
	}
	effScope, effColl := c.resolveStorageScopeCollection(target, hasCBBackend)
	if effScope != DefaultScopeName && effColl == DefaultCollectionName {
		return fmt.Errorf("storage.collection must be non-default when resolved storage scope is %q", effScope)
	}
	return nil
}

func (c *Dcp) resolveStorageScopeCollection(target string, hasCBBackend bool) (string, string) {
	scope := DefaultScopeName
	collection := DefaultCollectionName
	usesMeta := target == StorageTargetMetadata || ((target == "" || target == StorageTargetAuto) && hasCBBackend)
	if usesMeta {
		if metaCfg, err := c.ParseCouchbaseMetadata(); err == nil && metaCfg != nil {
			if metaCfg.Scope != "" {
				scope = metaCfg.Scope
			}
			if metaCfg.Collection != "" {
				collection = metaCfg.Collection
			}
		} else if c.Metadata.Config != nil {
			if s := strings.TrimSpace(c.Metadata.Config[CouchbaseMetadataScopeConfig]); s != "" {
				scope = s
			}
			if col := strings.TrimSpace(c.Metadata.Config[CouchbaseMetadataCollectionConfig]); col != "" {
				collection = col
			}
		}
	}
	if c.Storage.Scope != "" {
		scope = c.Storage.Scope
	}
	if c.Storage.Collection != "" {
		collection = c.Storage.Collection
	}
	return scope, collection
}

func (c *Dcp) validateRPCTLS() error {
	tlsCfg := c.LeaderElection.RPC.TLS
	if !tlsCfg.Enabled {
		return nil
	}
	if strings.TrimSpace(tlsCfg.CertPath) == "" || strings.TrimSpace(tlsCfg.KeyPath) == "" {
		return errors.New("leaderElection.rpc.tls.certPath and leaderElection.rpc.tls.keyPath are required when tls is enabled")
	}
	if tlsCfg.ClientAuth && strings.TrimSpace(tlsCfg.CAPath) == "" {
		return errors.New("leaderElection.rpc.tls.caPath is required when leaderElection.rpc.tls.clientAuth is enabled")
	}
	return nil
}

func (c *Dcp) EffectiveAssignmentStrategy() string {
	if strings.TrimSpace(c.Dcp.Group.Membership.AssignmentStrategy) == VBucketAssignmentConsistent {
		return VBucketAssignmentConsistent
	}
	return VBucketAssignmentRange
}

func (c *Dcp) validateMembershipAssignment() error {
	switch strings.TrimSpace(c.Dcp.Group.Membership.AssignmentStrategy) {
	case "", VBucketAssignmentRange, VBucketAssignmentConsistent:
		return nil
	default:
		return fmt.Errorf(
			"invalid dcp.group.membership.assignmentStrategy %q: must be %q or %q",
			c.Dcp.Group.Membership.AssignmentStrategy,
			VBucketAssignmentRange,
			VBucketAssignmentConsistent,
		)
	}
}

func (c *Dcp) validateInitialOffsets() error {
	if len(c.Checkpoint.InitialOffsets) == 0 {
		return errors.New("checkpoint.initialOffsets is required when checkpoint.autoReset is \"offsets\"")
	}
	for vbID, off := range c.Checkpoint.InitialOffsets {
		if off.EndSeqNo == 0 && off.StartSeqNo > 0 {
			return fmt.Errorf("checkpoint.initialOffsets[%d] has startSeqNo %d with endSeqNo 0", vbID, off.StartSeqNo)
		}
		if off.EndSeqNo > 0 && off.StartSeqNo > off.EndSeqNo {
			return fmt.Errorf("checkpoint.initialOffsets[%d] has startSeqNo %d > endSeqNo %d", vbID, off.StartSeqNo, off.EndSeqNo)
		}
		if off.EndSeqNo > 0 && (off.SeqNo < off.StartSeqNo || off.SeqNo > off.EndSeqNo) {
			return fmt.Errorf(
				"checkpoint.initialOffsets[%d] has seqNo %d outside snapshot [%d, %d]",
				vbID, off.SeqNo, off.StartSeqNo, off.EndSeqNo,
			)
		}
	}
	return nil
}

func (c *Dcp) validateSeekAndTimeWindow() error {
	autoReset := strings.TrimSpace(c.Checkpoint.AutoReset)
	switch autoReset {
	case "", CheckpointAutoResetEarliest, CheckpointAutoResetLatest:
	case CheckpointAutoResetTimestamp:
		if c.Checkpoint.StartTime == nil || c.Checkpoint.StartTime.IsZero() {
			return errors.New("checkpoint.startTime is required when checkpoint.autoReset is \"timestamp\"")
		}
	case CheckpointAutoResetOffsets:
		if err := c.validateInitialOffsets(); err != nil {
			return err
		}
	default:
		return fmt.Errorf(
			"invalid checkpoint.autoReset %q: must be %q, %q, %q, or %q",
			c.Checkpoint.AutoReset,
			CheckpointAutoResetEarliest,
			CheckpointAutoResetLatest,
			CheckpointAutoResetTimestamp,
			CheckpointAutoResetOffsets,
		)
	}

	if c.Dcp.EndTime != nil {
		if c.Dcp.EndTime.IsZero() {
			return errors.New("dcp.endTime cannot be zero")
		}
		if !c.IsDcpModeFinite() {
			return errors.New("dcp.endTime requires dcp.mode to be \"finite\"")
		}
		if c.Checkpoint.StartTime != nil && c.Dcp.EndTime.Before(*c.Checkpoint.StartTime) {
			return errors.New("dcp.endTime cannot be before checkpoint.startTime")
		}
		if c.Dcp.Listener.SkipUntil != nil && c.Dcp.EndTime.Before(*c.Dcp.Listener.SkipUntil) {
			return errors.New("dcp.endTime cannot be before dcp.listener.skipUntil")
		}
	}

	return nil
}

func (c *Dcp) validatePrefetch() error {
	if c.Dcp.Prefetch.Workers < 0 || c.Dcp.Prefetch.Workers > MaxPrefetchWorkers {
		return fmt.Errorf("dcp.prefetch.workers must be between 0 and %d, got %d", MaxPrefetchWorkers, c.Dcp.Prefetch.Workers)
	}
	if !c.Dcp.Prefetch.Enabled || c.Dcp.Prefetch.BufferSize == nil {
		return nil
	}
	size, err := helpers.ParseUnionIntOrStringValue(c.Dcp.Prefetch.BufferSize)
	if err != nil {
		return fmt.Errorf("invalid dcp.prefetch.bufferSize: %w", err)
	}
	if size > maxBufferSizeBytes {
		return fmt.Errorf("dcp.prefetch.bufferSize must not exceed %d bytes, got %d", maxBufferSizeBytes, size)
	}
	if size <= 0 {
		return fmt.Errorf("dcp.prefetch.bufferSize must be greater than 0, got %d", size)
	}
	return nil
}

func (c *Dcp) validateModeAndCheckpoint() error {
	switch DcpMode(strings.TrimSpace(string(c.Dcp.Mode))) {
	case "", DcpModeInfinite, DcpModeFinite:
	default:
		return fmt.Errorf("invalid dcp.mode %q: must be %q or %q", c.Dcp.Mode, DcpModeInfinite, DcpModeFinite)
	}

	switch strings.TrimSpace(c.Checkpoint.Type) {
	case "", "auto", "manual":
	default:
		return fmt.Errorf("invalid checkpoint.type %q: must be \"auto\" or \"manual\"", c.Checkpoint.Type)
	}

	return nil
}

func isSupportedSizeValueType(val any) bool {
	switch val.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, string:
		return true
	default:
		return false
	}
}

const maxBufferSizeBytes = 1 << 30 // 1 GiB upper bound to prevent int overflow in gocbcore

func (c *Dcp) validateBufferSizes() error {
	for _, field := range []struct {
		val  any
		name string
	}{
		{val: c.ConnectionBufferSize, name: "connectionBufferSize"},
		{val: c.Dcp.BufferSize, name: "dcp.bufferSize"},
		{val: c.Dcp.ConnectionBufferSize, name: "dcp.connectionBufferSize"},
	} {
		if field.val == nil {
			continue
		}
		if !isSupportedSizeValueType(field.val) {
			return fmt.Errorf("invalid %s: unsupported type %T", field.name, field.val)
		}
		size, err := helpers.ParseUnionIntOrStringValue(field.val)
		if err != nil {
			return fmt.Errorf("invalid %s: %w", field.name, err)
		}
		if size <= 0 {
			return fmt.Errorf("%s must be greater than 0, got %d", field.name, size)
		}
		if size > maxBufferSizeBytes {
			return fmt.Errorf("%s must not exceed %d bytes, got %d", field.name, maxBufferSizeBytes, size)
		}
	}
	return nil
}

func isValidMetricLabelName(name string) bool {
	if name == "" || strings.HasPrefix(name, "__") || name == "le" || name == "quantile" {
		return false
	}
	for i := range len(name) {
		ch := name[i]
		isLetter := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func (c *Dcp) GetDcpAgentPriority() gocbcore.DcpAgentPriority {
	switch strings.ToLower(strings.TrimSpace(c.Dcp.Config.Priority)) {
	case "", DcpPriorityLow:
		return gocbcore.DcpAgentPriorityLow
	case DcpPriorityMedium:
		return gocbcore.DcpAgentPriorityMed
	case DcpPriorityHigh:
		return gocbcore.DcpAgentPriorityHigh
	default:
		logger.Log.Warn("invalid dcp config priority, falling back", "priority", c.Dcp.Config.Priority, "fallback", DcpPriorityLow)
		return gocbcore.DcpAgentPriorityLow
	}
}

func (c *Dcp) parseFileMetadata() (string, error) {
	fileName, ok := c.Metadata.Config[FileMetadataFileNameConfig]
	if !ok {
		return "", errors.New("file metadata file name is not set")
	}
	if fileName == "" {
		return "", errors.New("file metadata file name is empty")
	}
	return fileName, nil
}

func (c *Dcp) GetFileMetadata() string {
	fileName, err := c.parseFileMetadata()
	if err != nil {
		logger.Log.Error("error while get metadata file name", "error", err)
		panic(err)
	}
	return fileName
}

type CouchbaseMembership struct {
	ExpirySeconds              uint32        `yaml:"expirySeconds"`
	HeartbeatInterval          time.Duration `yaml:"heartbeatInterval"`
	HeartbeatToleranceDuration time.Duration `yaml:"heartbeatToleranceDuration"`
	MonitorInterval            time.Duration `yaml:"monitorInterval"`
	WatchInterval              time.Duration `yaml:"watchInterval"`
	Timeout                    time.Duration `yaml:"timeout"`
}

func parsePositiveDurationErr(raw string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		if err == nil {
			err = fmt.Errorf("duration must be positive: %s", raw)
		}
		return 0, err
	}
	return d, nil
}

func (c *Dcp) parseCouchbaseMembership() (*CouchbaseMembership, error) {
	couchbaseMembership := CouchbaseMembership{
		ExpirySeconds:              120,
		HeartbeatInterval:          5 * time.Second,
		HeartbeatToleranceDuration: 15 * time.Second,
		MonitorInterval:            10 * time.Second,
		WatchInterval:              time.Second,
		Timeout:                    10 * time.Second,
	}

	if expirySeconds, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipExpirySecondsConfig]; ok {
		parsedExpirySeconds, err := strconv.ParseUint(expirySeconds, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("error while parse membership expiry seconds: %w", err)
		}
		couchbaseMembership.ExpirySeconds = uint32(parsedExpirySeconds)
	}

	if heartbeatInterval, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipHeartbeatIntervalConfig]; ok {
		d, err := parsePositiveDurationErr(heartbeatInterval)
		if err != nil {
			return nil, fmt.Errorf("error while parse membership heartbeat interval: %w", err)
		}
		couchbaseMembership.HeartbeatInterval = d
	}

	if heartbeatToleranceDuration, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipHeartbeatToleranceConfig]; ok {
		d, err := parsePositiveDurationErr(heartbeatToleranceDuration)
		if err != nil {
			return nil, fmt.Errorf("error while parse membership heartbeat tolerance duration: %w", err)
		}
		couchbaseMembership.HeartbeatToleranceDuration = d
	}

	if monitorInterval, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipMonitorIntervalConfig]; ok {
		d, err := parsePositiveDurationErr(monitorInterval)
		if err != nil {
			return nil, fmt.Errorf("error while parse membership monitor interval: %w", err)
		}
		couchbaseMembership.MonitorInterval = d
	}

	if watchInterval, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipWatchIntervalConfig]; ok {
		d, err := parsePositiveDurationErr(watchInterval)
		if err != nil {
			return nil, fmt.Errorf("error while parse membership watch interval: %w", err)
		}
		couchbaseMembership.WatchInterval = d
	}

	if timeout, ok := c.Dcp.Group.Membership.Config[CouchbaseMembershipTimeoutConfig]; ok {
		d, err := parsePositiveDurationErr(timeout)
		if err != nil {
			return nil, fmt.Errorf("error while parse membership timeout: %w", err)
		}
		couchbaseMembership.Timeout = d
	}

	if couchbaseMembership.HeartbeatInterval > time.Duration(math.MaxInt64)-couchbaseMembership.HeartbeatToleranceDuration {
		return nil, errors.New("membership heartbeatInterval + heartbeatToleranceDuration overflows duration")
	}

	return &couchbaseMembership, nil
}

func (c *Dcp) GetCouchbaseMembership() *CouchbaseMembership {
	m, err := c.parseCouchbaseMembership()
	if err != nil {
		logger.Log.Error("error while parse couchbase membership", "error", err)
		panic(err)
	}
	return m
}

type KubernetesLeaderElector struct {
	LeaseLockName      string        `yaml:"leaseLockName"`
	LeaseLockNamespace string        `yaml:"leaseLockNamespace"`
	LeaseDuration      time.Duration `yaml:"leaseDuration"`
	RenewDeadline      time.Duration `yaml:"renewDeadline"`
	RetryPeriod        time.Duration `yaml:"retryPeriod"`
}

func (c *Dcp) parseKubernetesLeaderElector() (*KubernetesLeaderElector, error) {
	kubernetesLeaderElector := KubernetesLeaderElector{
		LeaseDuration: 8 * time.Second,
		RenewDeadline: 5 * time.Second,
		RetryPeriod:   1 * time.Second,
	}

	leaseLockName, ok := c.LeaderElection.Config[KubernetesLeaderElectorLeaseLockNameConfig]
	if ok && strings.TrimSpace(leaseLockName) != "" {
		kubernetesLeaderElector.LeaseLockName = leaseLockName
	} else {
		return nil, errors.New("leaseLockName is not defined")
	}

	leaseLockNamespace, ok := c.LeaderElection.Config[KubernetesLeaderElectorLeaseLockNamespaceConfig]
	if ok && strings.TrimSpace(leaseLockNamespace) != "" {
		kubernetesLeaderElector.LeaseLockNamespace = leaseLockNamespace
	} else {
		return nil, errors.New("leaseLockNamespace is not defined")
	}

	if leaseDuration, ok := c.LeaderElection.Config[KubernetesLeaderElectorLeaseDurationConfig]; ok {
		d, err := parsePositiveDurationErr(leaseDuration)
		if err != nil {
			return nil, fmt.Errorf("error while parse leader election lease duration: %w", err)
		}
		kubernetesLeaderElector.LeaseDuration = d
	}

	if renewDeadline, ok := c.LeaderElection.Config[KubernetesLeaderElectorRenewDeadlineConfig]; ok {
		d, err := parsePositiveDurationErr(renewDeadline)
		if err != nil {
			return nil, fmt.Errorf("error while parse leader election renew deadline: %w", err)
		}
		kubernetesLeaderElector.RenewDeadline = d
	}

	if retryPeriod, ok := c.LeaderElection.Config[KubernetesLeaderElectorRetryPeriodConfig]; ok {
		d, err := parsePositiveDurationErr(retryPeriod)
		if err != nil {
			return nil, fmt.Errorf("error while parse leader election retry period: %w", err)
		}
		kubernetesLeaderElector.RetryPeriod = d
	}

	const leaderElectionJitterFactor = 1.2
	if kubernetesLeaderElector.LeaseDuration >= time.Duration(math.MaxInt32)*time.Second {
		return nil, errors.New("leader election leaseDuration exceeds int32 seconds limit")
	}
	if kubernetesLeaderElector.LeaseDuration <= kubernetesLeaderElector.RenewDeadline ||
		kubernetesLeaderElector.LeaseDuration-kubernetesLeaderElector.RenewDeadline <= kubernetesLeaderElector.RetryPeriod ||
		float64(kubernetesLeaderElector.RenewDeadline) <= leaderElectionJitterFactor*float64(kubernetesLeaderElector.RetryPeriod) {
		return nil, errors.New("leader election requires leaseDuration > renewDeadline + retryPeriod and renewDeadline > 1.2*retryPeriod")
	}

	return &kubernetesLeaderElector, nil
}

func (c *Dcp) GetKubernetesLeaderElector() *KubernetesLeaderElector {
	le, err := c.parseKubernetesLeaderElector()
	if err != nil {
		logger.Log.Error("error while creating leader elector", "error", err)
		panic(err)
	}
	return le
}

type CouchbaseMetadata struct {
	Username             string        `yaml:"username"`
	Password             string        `yaml:"password"`
	Bucket               string        `yaml:"bucket"`
	Scope                string        `yaml:"scope"`
	Collection           string        `yaml:"collection"`
	RootCAPath           string        `yaml:"rootCAPath"`
	Hosts                []string      `yaml:"hosts"`
	MaxQueueSize         int           `yaml:"maxQueueSize"`
	MaxConcurrency       int           `yaml:"maxConcurrency"`
	ConnectionBufferSize uint          `yaml:"connectionBufferSize"`
	ConnectionTimeout    time.Duration `yaml:"connectionTimeout"`
	SecureConnection     bool          `yaml:"secureConnection"`
}

func parseMetadataHosts(raw string) []string {
	parts := strings.Split(raw, ",")
	cleaned := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			cleaned = append(cleaned, trimmed)
		}
	}
	return cleaned
}

func (c *Dcp) applyCouchbaseMetadataStrings(m *CouchbaseMetadata) {
	if hosts, ok := c.Metadata.Config[CouchbaseMetadataHostsConfig]; ok {
		if cleaned := parseMetadataHosts(hosts); len(cleaned) > 0 {
			m.Hosts = cleaned
		}
	}
	if username, ok := c.Metadata.Config[CouchbaseMetadataUsernameConfig]; ok {
		m.Username = username
	}
	if password, ok := c.Metadata.Config[CouchbaseMetadataPasswordConfig]; ok {
		m.Password = password
	}
	if bucket, ok := c.Metadata.Config[CouchbaseMetadataBucketConfig]; ok {
		m.Bucket = bucket
	}
	if scope, ok := c.Metadata.Config[CouchbaseMetadataScopeConfig]; ok {
		m.Scope = scope
	}
	if collection, ok := c.Metadata.Config[CouchbaseMetadataCollectionConfig]; ok {
		m.Collection = collection
	}
	if rootCAPath, ok := c.Metadata.Config[CouchbaseMetadataRootCAPathConfig]; ok {
		m.RootCAPath = rootCAPath
	}
}

func (c *Dcp) parseCouchbaseMetadata() (*CouchbaseMetadata, error) {
	couchbaseMetadata := CouchbaseMetadata{
		Hosts:                c.Hosts,
		Username:             c.Username,
		Password:             c.Password,
		Bucket:               c.BucketName,
		Scope:                DefaultScopeName,
		Collection:           DefaultCollectionName,
		MaxQueueSize:         2048,
		MaxConcurrency:       64,
		ConnectionBufferSize: 524288, // 512 KB
		ConnectionTimeout:    time.Minute,
		SecureConnection:     c.SecureConnection,
		RootCAPath:           c.RootCAPath,
	}

	c.applyCouchbaseMetadataStrings(&couchbaseMetadata)

	if maxQueueSize, ok := c.Metadata.Config[CouchbaseMetadataMaxQueueSizeConfig]; ok {
		v, err := helpers.ParseUnionIntOrStringValue(maxQueueSize)
		if err != nil || v <= 0 {
			if err == nil {
				err = fmt.Errorf("metadata maxQueueSize must be positive: %s", maxQueueSize)
			}
			return nil, fmt.Errorf("error while parse metadata maxQueueSize: %w", err)
		}
		couchbaseMetadata.MaxQueueSize = v
	}

	if maxConc, ok := c.Metadata.Config[CouchbaseMetadataMaxConcurrencyConfig]; ok {
		v, err := strconv.Atoi(strings.TrimSpace(maxConc))
		if err != nil || v <= 0 {
			if err == nil {
				err = fmt.Errorf("metadata maxConcurrency must be positive: %s", maxConc)
			}
			return nil, fmt.Errorf("error while parse metadata maxConcurrency: %w", err)
		}
		couchbaseMetadata.MaxConcurrency = v
	}

	if connectionBufferSize, ok := c.Metadata.Config[CouchbaseMetadataConnectionBufferSizeConfig]; ok {
		v, err := helpers.ParseUnionIntOrStringValue(connectionBufferSize)
		if err != nil || v <= 0 {
			if err == nil {
				err = fmt.Errorf("metadata connectionBufferSize must be positive: %s", connectionBufferSize)
			}
			return nil, fmt.Errorf("error while parse metadata connectionBufferSize: %w", err)
		}
		couchbaseMetadata.ConnectionBufferSize = uint(v)
	}

	if connectionTimeout, ok := c.Metadata.Config[CouchbaseMetadataConnectionTimeoutConfig]; ok {
		d, err := parsePositiveDurationErr(connectionTimeout)
		if err != nil {
			return nil, fmt.Errorf("error while parse metadata connection timeout: %w", err)
		}
		couchbaseMetadata.ConnectionTimeout = d
	}

	if secureConnection, ok := c.Metadata.Config[CouchbaseMetadataSecureConnectionConfig]; ok {
		v, err := strconv.ParseBool(secureConnection)
		if err != nil {
			return nil, fmt.Errorf("error while parse metadata secure connection: %w", err)
		}
		couchbaseMetadata.SecureConnection = v
	}

	return &couchbaseMetadata, nil
}

// LogValue implements slog.LogValuer with password and host credentials redacted.
func (m CouchbaseMetadata) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("bucket", m.Bucket),
		slog.String("scope", m.Scope),
		slog.String("collection", m.Collection),
		slog.String("username", m.Username),
		slog.String("password", "*****"),
		slog.Any("hosts", redactHostList(m.Hosts)),
		slog.Bool("secureConnection", m.SecureConnection),
	)
}

// String implements fmt.Stringer with password and host credentials redacted.
func (m CouchbaseMetadata) String() string {
	return fmt.Sprintf(
		"CouchbaseMetadata{bucket=%q, scope=%q, collection=%q, username=%q, password=\"*****\", hosts=%q}",
		m.Bucket, m.Scope, m.Collection, m.Username, redactHostList(m.Hosts),
	)
}

// ParseCouchbaseMetadata parses metadata.config without panicking.
func (c *Dcp) ParseCouchbaseMetadata() (*CouchbaseMetadata, error) {
	if c == nil {
		return nil, errors.New("dcp config is nil")
	}
	return c.parseCouchbaseMetadata()
}

func (c *Dcp) GetCouchbaseMetadata() *CouchbaseMetadata {
	m, err := c.parseCouchbaseMetadata()
	if err != nil {
		logger.Log.Error("error while parse couchbase metadata", "error", err)
		panic(err)
	}
	return m
}

// ApplyDefaultsWithoutLoggingErr populates configuration defaults without mutating
// the process-wide logger and returns an error on invalid environment overrides.
func (c *Dcp) ApplyDefaultsWithoutLoggingErr() error {
	c.applyDefaultRollbackMitigation()
	c.applyDefaultCheckpoint()
	c.applyDefaultHealthCheck()
	if err := c.applyDefaultGroupMembershipErr(); err != nil {
		return err
	}
	c.applyDefaultConnectionTimeout()
	c.applyDefaultCollections()
	c.applyDefaultScopeName()
	c.applyDefaultConnectionBufferSize()
	c.applyDefaultMaxQueueSize()
	c.applyDefaultMetrics()
	c.applyDefaultAPI()
	c.applyDefaultLeaderElection()
	c.applyDefaultDcp()
	c.applyDefaultMetadata()
	c.applyDefaultStorage()
	return nil
}

// ApplyDefaultsWithoutLogging populates configuration defaults without mutating the process-wide logger.
func (c *Dcp) ApplyDefaultsWithoutLogging() {
	if err := c.ApplyDefaultsWithoutLoggingErr(); err != nil {
		logger.Log.Error("error while membership configuration", "error", err)
		panic(err)
	}
}

// ApplyLogging initializes the default logger according to c.Logging.Level when no custom logger is set.
func (c *Dcp) ApplyLogging() {
	c.applyLogging()
}

func (c *Dcp) ApplyDefaults() {
	c.ApplyDefaultsWithoutLogging()
	c.applyLogging()
}

func (c *Dcp) applyDefaultRollbackMitigation() {
	if c.RollbackMitigation.Interval <= 0 {
		c.RollbackMitigation.Interval = time.Second
	}

	if c.RollbackMitigation.ConfigWatchInterval <= 0 {
		c.RollbackMitigation.ConfigWatchInterval = 10 * time.Second
	}
}

func (c *Dcp) applyDefaultCheckpoint() {
	if c.Checkpoint.Interval <= 0 {
		c.Checkpoint.Interval = time.Minute
	}

	if c.Checkpoint.Timeout <= 0 {
		c.Checkpoint.Timeout = time.Minute
	}

	c.Checkpoint.Type = strings.TrimSpace(c.Checkpoint.Type)
	if c.Checkpoint.Type == "" {
		c.Checkpoint.Type = "auto"
	}

	c.Checkpoint.AutoReset = strings.TrimSpace(c.Checkpoint.AutoReset)
	if c.Checkpoint.AutoReset == "" {
		c.Checkpoint.AutoReset = "earliest"
	}
}

func (c *Dcp) applyDefaultHealthCheck() {
	if c.HealthCheck.Interval <= 0 {
		c.HealthCheck.Interval = time.Minute
	}

	if c.HealthCheck.Timeout <= 0 {
		c.HealthCheck.Timeout = time.Minute
	}
}

func (c *Dcp) applyDefaultGroupMembership() {
	if err := c.applyDefaultGroupMembershipErr(); err != nil {
		logger.Log.Error("error while membership configuration", "error", err)
		panic(err)
	}
}

func (c *Dcp) applyDefaultGroupMembershipErr() error {
	if c.Dcp.Group.Membership.RebalanceDelay <= 0 {
		c.Dcp.Group.Membership.RebalanceDelay = 5 * time.Second
	}

	if c.Dcp.Group.Membership.TotalMembers == 0 {
		c.Dcp.Group.Membership.TotalMembers = 1
	}

	if c.Dcp.Group.Membership.MemberNumber == 0 {
		c.Dcp.Group.Membership.MemberNumber = 1
	}

	c.Dcp.Group.Membership.Type = strings.TrimSpace(c.Dcp.Group.Membership.Type)
	if c.Dcp.Group.Membership.Type == "" {
		c.Dcp.Group.Membership.Type = MembershipTypeCouchbase
	}

	if strings.TrimSpace(c.Dcp.Group.Membership.AssignmentStrategy) == "" {
		c.Dcp.Group.Membership.AssignmentStrategy = VBucketAssignmentRange
	}

	if totalMembersFromEnvVariable := os.Getenv("GO_DCP__DCP_GROUP_MEMBERSHIP_TOTALMEMBERS"); totalMembersFromEnvVariable != "" {
		t, err := strconv.Atoi(totalMembersFromEnvVariable)
		if err != nil {
			return errors.New("a non-integer environment variable was entered for 'totalMembers'")
		}
		c.Dcp.Group.Membership.TotalMembers = t
	}

	if memberNumberFromEnvVariable := os.Getenv("GO_DCP__DCP_GROUP_MEMBERSHIP_MEMBERNUMBER"); memberNumberFromEnvVariable != "" {
		t, err := strconv.Atoi(memberNumberFromEnvVariable)
		if err != nil {
			return errors.New("a non-integer environment variable was entered for 'memberNumber'")
		}
		c.Dcp.Group.Membership.MemberNumber = t
	}
	return nil
}

func (c *Dcp) applyDefaultConnectionTimeout() {
	if c.Dcp.ConnectionTimeout <= 0 {
		c.Dcp.ConnectionTimeout = time.Minute
	}

	if c.ConnectionTimeout <= 0 {
		c.ConnectionTimeout = time.Minute
	}
}

func (c *Dcp) validateScopes() error {
	if len(c.Scopes) == 0 {
		if c.IsAllScopes() && len(c.CollectionNames) > 0 {
			for _, name := range c.CollectionNames {
				if name != WildcardCollectionName {
					return fmt.Errorf("collectionNames cannot specify explicit collection %q when scopeName is %q", name, WildcardScopeName)
				}
			}
		}
		return nil
	}
	if strings.TrimSpace(c.ScopeName) != "" || len(c.CollectionNames) > 0 {
		return errors.New("scopes cannot be combined with scopeName or collectionNames")
	}
	seenScopes := make(map[string]struct{}, len(c.Scopes))
	hasWildcardScope := false
	for i, sf := range c.Scopes {
		name := strings.TrimSpace(sf.Name)
		if name == "" || !utf8.ValidString(name) {
			return fmt.Errorf("scopes[%d].name must be a non-empty valid UTF-8 string", i)
		}
		if _, dup := seenScopes[name]; dup {
			return fmt.Errorf("duplicate scope %q in scopes", name)
		}
		seenScopes[name] = struct{}{}
		if name == WildcardScopeName {
			hasWildcardScope = true
		}
		if err := validateScopeCollections(i, name, sf.Collections); err != nil {
			return err
		}
	}
	if hasWildcardScope && len(c.Scopes) > 1 {
		return fmt.Errorf("scopes cannot combine wildcard scope %q with explicit scopes", WildcardScopeName)
	}
	return nil
}

func validateScopeCollections(idx int, scopeName string, collections []string) error {
	if len(collections) == 0 {
		return fmt.Errorf("scopes[%d].collections must not be empty for scope %q", idx, scopeName)
	}
	for _, col := range collections {
		trimmed := strings.TrimSpace(col)
		if trimmed == "" || !utf8.ValidString(trimmed) {
			return fmt.Errorf("scopes[%d].collections contains an empty or invalid UTF-8 collection name", idx)
		}
		if scopeName == WildcardScopeName && trimmed != WildcardCollectionName {
			return fmt.Errorf(
				"scopes[%d].collections cannot specify explicit collection %q when scope is %q",
				idx, trimmed, WildcardScopeName,
			)
		}
	}
	return nil
}

func (c *Dcp) applyDefaultCollections() {
	if len(c.Scopes) > 0 {
		for i := range c.Scopes {
			c.Scopes[i].Name = strings.TrimSpace(c.Scopes[i].Name)
			for j := range c.Scopes[i].Collections {
				c.Scopes[i].Collections[j] = strings.TrimSpace(c.Scopes[i].Collections[j])
			}
		}
		return
	}
	if len(c.CollectionNames) == 0 {
		if c.IsAllScopes() {
			c.CollectionNames = []string{WildcardCollectionName}
		} else {
			c.CollectionNames = []string{DefaultCollectionName}
		}
	}
}

func (c *Dcp) applyDefaultScopeName() {
	if len(c.Scopes) > 0 {
		return
	}
	if c.ScopeName == "" {
		c.ScopeName = DefaultScopeName
	}
}

func (c *Dcp) applyDefaultConnectionBufferSize() {
	if c.ConnectionBufferSize == nil {
		c.ConnectionBufferSize = helpers.ResolveUnionIntOrStringValue("512kb")
	}
}

func (c *Dcp) applyDefaultMaxQueueSize() {
	if c.MaxQueueSize <= 0 {
		c.MaxQueueSize = 2048
	}
}

func (c *Dcp) applyDefaultMetrics() {
	if c.Metric.Path == "" {
		c.Metric.Path = "/metrics"
	}
}

func (c *Dcp) applyDefaultAPI() {
	if c.API.Port == 0 {
		c.API.Port = 8080
	}
}

func (c *Dcp) applyDefaultLeaderElection() {
	c.LeaderElection.Type = strings.TrimSpace(c.LeaderElection.Type)
	if c.LeaderElection.Type == "" {
		c.LeaderElection.Type = "kubernetes"
	}

	if c.LeaderElection.RPC.Port == 0 {
		c.LeaderElection.RPC.Port = 8081
	}
}

// DefaultPrefetchWorkers returns the default worker count when dcp.prefetch.enabled
// is true and dcp.prefetch.workers is unset (0): runtime.GOMAXPROCS(0) clamped to
// [1, MaxPrefetchWorkers], avoiding single-worker serialization across multi-node clusters.
func DefaultPrefetchWorkers() int {
	w := runtime.GOMAXPROCS(0)
	if w < 1 {
		return 1
	}
	if w > MaxPrefetchWorkers {
		return MaxPrefetchWorkers
	}
	return w
}

// DefaultBatchWorkers bounds automatic mapping parallelism by the current CPU budget.
func DefaultBatchWorkers() int {
	return min(MaxBatchWorkers, max(1, runtime.GOMAXPROCS(0)))
}

// EffectiveBatchWorkers returns the per-batch mapping limit for a validated configuration.
func (c *Dcp) EffectiveBatchWorkers() int {
	p := c.Dcp.Batch.Parallel
	if !p.Enabled {
		return 1
	}
	if p.Workers == 0 {
		return DefaultBatchWorkers()
	}
	return p.Workers
}

func (c *Dcp) applyDefaultDcp() {
	if p := &c.Dcp.Batch.Parallel; p.Enabled && p.Workers == 0 {
		p.Workers = DefaultBatchWorkers()
	}
	c.Dcp.Mode = DcpMode(strings.TrimSpace(string(c.Dcp.Mode)))

	if c.Dcp.BufferSize == nil {
		c.Dcp.BufferSize = helpers.ResolveUnionIntOrStringValue("4mb")
	}

	if c.Dcp.ConnectionBufferSize == nil {
		c.Dcp.ConnectionBufferSize = helpers.ResolveUnionIntOrStringValue("1mb")
	}

	if c.Dcp.MaxQueueSize <= 0 {
		c.Dcp.MaxQueueSize = 2048
	}

	if c.Dcp.Prefetch.Enabled {
		if c.Dcp.Prefetch.BufferSize == nil {
			if parsed, err := helpers.ParseUnionIntOrStringValue(c.Dcp.BufferSize); err == nil {
				c.Dcp.Prefetch.BufferSize = parsed
			} else {
				c.Dcp.Prefetch.BufferSize = c.Dcp.BufferSize
			}
		}
		if c.Dcp.Prefetch.Workers == 0 {
			c.Dcp.Prefetch.Workers = DefaultPrefetchWorkers()
		}
	}
}

func (c *Dcp) applyDefaultMetadata() {
	c.Metadata.Type = strings.TrimSpace(c.Metadata.Type)
	if c.Metadata.Type == "" {
		c.Metadata.Type = MetadataTypeCouchbase
	}
}

func (c *Dcp) applyDefaultStorage() {
	c.Storage.Target = strings.ToLower(strings.TrimSpace(c.Storage.Target))
	if c.Storage.Target == "" {
		c.Storage.Target = StorageTargetAuto
	}
	if c.Storage.DefaultWatchInterval == 0 {
		c.Storage.DefaultWatchInterval = DefaultStorageWatchInterval
	}
	if c.Storage.MaxValueSizeBytes == 0 {
		c.Storage.MaxValueSizeBytes = DefaultStorageMaxValueSizeBytes
	}
	if c.Storage.MaxWatchers == 0 {
		c.Storage.MaxWatchers = DefaultStorageMaxWatchers
	}
}

func (c *Dcp) applyLogging() {
	if logger.IsCustom() {
		return
	}

	loggingLevel := strings.TrimSpace(c.Logging.Level)
	if loggingLevel == "" {
		c.Logging.Level = logger.INFO
		logger.InitDefaultLoggerIfUnset(logger.INFO)
		return
	}

	c.Logging.Level = loggingLevel
	if _, err := logger.ParseLevel(loggingLevel); err != nil {
		return
	}

	logger.InitDefaultLoggerIfNotCustom(c.Logging.Level)
}
