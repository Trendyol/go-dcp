package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

func TestJSONShape(t *testing.T) {
	var buf bytes.Buffer
	l := New(newDefaultSlog(&buf, slog.LevelInfo))
	l.Info("connected", "hosts", "localhost", "bucket", "beer")
	l.Debug("hidden")
	l.Trace("also hidden")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("got %d lines: %s", len(lines), buf.String())
	}

	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatal(err)
	}
	if rec["msg"] != "connected" || rec["level"] != "INFO" {
		t.Fatalf("unexpected record: %v", rec)
	}
	if rec["hosts"] != "localhost" || rec["bucket"] != "beer" {
		t.Fatalf("attrs: %v", rec)
	}
	if _, ok := rec["time"]; !ok {
		t.Fatalf("missing time: %v", rec)
	}
}

func TestLevelsAndWarn(t *testing.T) {
	var buf bytes.Buffer
	l := New(newDefaultSlog(&buf, LevelTrace))
	l.Trace("t", "vbID", uint16(3))
	l.Debug("d")
	l.Info("i")
	l.Warn("w")
	l.Error("e", "error", stringError("dial failed"))

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("got %d lines: %s", len(lines), buf.String())
	}

	wantLevels := []string{"TRACE", "DEBUG", "INFO", "WARN", "ERROR"}
	for i, want := range wantLevels {
		var rec map[string]any
		if err := json.Unmarshal([]byte(lines[i]), &rec); err != nil {
			t.Fatal(err)
		}
		if rec["level"] != want {
			t.Fatalf("line %d level = %v, want %v", i, rec["level"], want)
		}
	}
}

func TestParseLevel(t *testing.T) {
	cases := []struct {
		in      string
		want    slog.Level
		wantErr bool
	}{
		{"error", slog.LevelError, false},
		{" WARN ", slog.LevelWarn, false},
		{"warning", slog.LevelWarn, false},
		{"", slog.LevelInfo, false},
		{"info", slog.LevelInfo, false},
		{"debug", slog.LevelDebug, false},
		{"trace", LevelTrace, false},
		{"verbose", 0, true},
	}

	for _, tc := range cases {
		got, err := ParseLevel(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("ParseLevel(%q) err=%v, wantErr=%v", tc.in, err, tc.wantErr)
		}
		if !tc.wantErr && got != tc.want {
			t.Errorf("ParseLevel(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

type sampleStringer string

func (s sampleStringer) String() string { return string(s) }

func TestFieldTypesAndNilFallback(t *testing.T) {
	var buf bytes.Buffer
	l := New(newDefaultSlog(&buf, slog.LevelInfo))

	now := time.Unix(1700000000, 0).UTC()
	l.Info(
		"all-types",
		"err", stringError("boom"),
		"str", "v",
		"bool", true,
		"int", int(-1),
		"uint16", uint16(3),
		"f64", float64(2.5),
		"dur", 250*time.Millisecond,
		"tm", now,
		"stringer", sampleStringer("hello"),
		"iface", map[string]int{"a": 1},
		"dangling",
	)

	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
		t.Fatal(err)
	}
	if rec["err"] != "boom" || rec["str"] != "v" || rec["bool"] != true ||
		rec["stringer"] != "hello" || rec["!BADKEY"] != "dangling" {
		t.Fatalf("unexpected fields: %v", rec)
	}

	// Nil logger falls back to slog.Default() without panicking.
	nilLogger := New(nil)
	if nilLogger.getBackend() == nil {
		t.Fatal("expected non-nil default backend from New(nil)")
	}
	var zeroLogger Logger
	if zeroLogger.getBackend() == nil {
		t.Fatal("expected non-nil default backend from zero-value Logger")
	}
}

func TestSetAndInitDefaultLogger(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	var buf bytes.Buffer
	Set(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if !IsCustom() {
		t.Fatal("expected IsCustom() to be true after Set")
	}

	Log.Debug("custom-msg", "bucket", "orders")
	if !strings.Contains(buf.String(), "custom-msg") {
		t.Fatalf("expected custom logger output, got %q", buf.String())
	}

	// Set(nil) falls back to slog.Default() cleanly.
	Set(nil)
	if !IsCustom() {
		t.Fatal("expected IsCustom() to be true after Set(nil)")
	}

	InitDefaultLogger(WARN)
	if IsCustom() {
		t.Fatal("expected IsCustom() to be false after InitDefaultLogger")
	}
}

func TestInitDefaultLogger_PanicsOnInvalidLevel(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on invalid log level")
		}
	}()

	InitDefaultLogger("invalid-level")
}

func TestSlogToCoreAndGoCbCoreLogger(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	levelCases := []struct {
		level slog.Level
		want  gocbcore.LogLevel
	}{
		{LevelTrace, gocbcore.LogMaxVerbosity},
		{slog.LevelDebug, gocbcore.LogDebug},
		{slog.LevelInfo, gocbcore.LogInfo},
		{slog.LevelWarn, gocbcore.LogWarn},
		{slog.LevelError, gocbcore.LogError},
		{slog.LevelError + 8, gocbcore.LogLevel(-1)},
	}
	for _, tc := range levelCases {
		var sink bytes.Buffer
		sl := slog.New(slog.NewJSONHandler(&sink, &slog.HandlerOptions{Level: tc.level}))
		if got := slogToCore(sl); got != tc.want {
			t.Errorf("slogToCore(%v) = %v, want %v", tc.level, got, tc.want)
		}
	}

	if got := coreToSlogLevel(gocbcore.LogError); got != slog.LevelError {
		t.Errorf("coreToSlogLevel(LogError) = %v", got)
	}
	if got := coreToSlogLevel(gocbcore.LogWarn); got != slog.LevelWarn {
		t.Errorf("coreToSlogLevel(LogWarn) = %v", got)
	}
	if got := coreToSlogLevel(gocbcore.LogInfo); got != slog.LevelInfo {
		t.Errorf("coreToSlogLevel(LogInfo) = %v", got)
	}
	if got := coreToSlogLevel(gocbcore.LogDebug); got != slog.LevelDebug {
		t.Errorf("coreToSlogLevel(LogDebug) = %v", got)
	}
	if got := coreToSlogLevel(gocbcore.LogTrace); got != LevelTrace {
		t.Errorf("coreToSlogLevel(LogTrace) = %v", got)
	}
	if got := coreToSlogLevel(gocbcore.LogLevel(99)); got != LevelTrace {
		t.Errorf("coreToSlogLevel(99) = %v", got)
	}

	var buf bytes.Buffer
	Set(newDefaultSlog(&buf, LevelTrace))

	cbLogger := &goCbCoreLogger{}
	cbLogger.setMaxLevel(gocbcore.LogInfo)
	if err := cbLogger.Log(gocbcore.LogDebug, 0, "filtered %d", 1); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Fatalf("expected debug log to be filtered, got %q", buf.String())
	}

	if err := cbLogger.Log(gocbcore.LogInfo, 0, "hello %s", "cb"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "hello cb") || !strings.Contains(buf.String(), `"component":"gocbcore"`) {
		t.Fatalf("unexpected gocbcore log output: %q", buf.String())
	}

	buf.Reset()
	cbLoggerAll := &goCbCoreLogger{}
	cbLoggerAll.setMaxLevel(gocbcore.LogLevel(100))
	if err := cbLoggerAll.Log(gocbcore.LogLevel(99), 0, "unknown level"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "unknown level") || !strings.Contains(buf.String(), `"level":"TRACE"`) {
		t.Fatalf("expected fallback trace log, got %q", buf.String())
	}
}

func TestLogger_ConcurrentSetAndLog(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				Log.Info("concurrent log", "k", "v")
				_ = IsCustom()
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 20 {
			Set(slog.New(slog.NewJSONHandler(&syncBuffer{}, &slog.HandlerOptions{Level: slog.LevelDebug})))
		}
	}()

	wg.Wait()
}

func TestInitDefaultLoggerIfUnset_PreservesExplicitLevel(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	InitDefaultLogger(DEBUG)
	if !Log.getBackend().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("expected debug level to be enabled after explicit InitDefaultLogger(DEBUG)")
	}

	InitDefaultLoggerIfUnset(INFO)
	if !Log.getBackend().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("expected InitDefaultLoggerIfUnset(INFO) not to clobber explicit DEBUG level")
	}

	// Custom logger must not be clobbered by InitDefaultLoggerIfNotCustom or concurrent InitDefaultLoggerIfUnset.
	var customBuf syncBuffer
	custom := slog.New(slog.NewJSONHandler(&customBuf, &slog.HandlerOptions{Level: slog.LevelError}))
	Set(custom)
	InitDefaultLoggerIfNotCustom(DEBUG)
	InitDefaultLoggerIfUnset(TRACE)
	if !IsCustom() {
		t.Fatal("expected IsCustom() to remain true after InitDefaultLoggerIfNotCustom")
	}
	if Log.getBackend().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("expected custom ERROR logger level not to be overwritten to DEBUG")
	}
	if gocbcoreLoggerInst.maxLevel.Load() != int32(gocbcore.LogError) {
		t.Fatalf("expected gocbcore maxLevel=%d, got %d", gocbcore.LogError, gocbcoreLoggerInst.maxLevel.Load())
	}

	// Concurrent Set / InitDefaultLoggerIfNotCustom / InitDefaultLoggerIfUnset must be race-free.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				InitDefaultLoggerIfNotCustom(DEBUG)
				InitDefaultLoggerIfUnset(INFO)
			}
		}()
	}
	wg.Wait()
	if !IsCustom() {
		t.Fatal("expected custom logger to survive concurrent default-init calls")
	}

	// Invalid levels return early without panicking or mutating state.
	InitDefaultLoggerIfNotCustom("not-a-level")
	InitDefaultLoggerIfUnset("not-a-level")

	// Non-custom InitDefaultLoggerIfNotCustom updates level and sets explicit=true.
	Log.mu.Lock()
	Log.custom = false
	Log.explicit = false
	Log.mu.Unlock()
	InitDefaultLoggerIfUnset(WARN)
	if !Log.getBackend().Enabled(context.Background(), slog.LevelWarn) || Log.getBackend().Enabled(context.Background(), slog.LevelInfo) {
		t.Fatal("expected InitDefaultLoggerIfUnset(WARN) to apply when unset")
	}
	InitDefaultLoggerIfNotCustom(DEBUG)
	if !Log.getBackend().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("expected InitDefaultLoggerIfNotCustom(DEBUG) to apply when not custom")
	}

	// goCbCoreLogger.Log skips when slog backend rejects a level that passed maxLevel.
	var errOnlyBuf syncBuffer
	Set(slog.New(slog.NewJSONHandler(&errOnlyBuf, &slog.HandlerOptions{Level: slog.LevelError})))
	cb := &goCbCoreLogger{}
	cb.setMaxLevel(gocbcore.LogDebug)
	if err := cb.Log(gocbcore.LogInfo, 0, "dropped by slog backend"); err != nil {
		t.Fatal(err)
	}
	if errOnlyBuf.buf.Len() != 0 {
		t.Fatalf("expected backend-filtered gocbcore log to produce no output, got %q", errOnlyBuf.buf.String())
	}
}

func TestGoCbCoreLogger_DynamicLevelVar(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	var levelVar slog.LevelVar
	levelVar.Set(slog.LevelInfo)
	var buf syncBuffer
	Set(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{
		Level:       &levelVar,
		ReplaceAttr: replaceTraceLevel,
	})))

	if err := gocbcoreLoggerInst.Log(gocbcore.LogDebug, 0, "hidden before bump"); err != nil {
		t.Fatal(err)
	}
	if buf.buf.Len() != 0 {
		t.Fatalf("expected debug log suppressed at INFO, got %q", buf.buf.String())
	}

	// Raise verbosity dynamically via LevelVar without calling logger.Set again.
	levelVar.Set(LevelTrace)
	if err := gocbcoreLoggerInst.Log(gocbcore.LogDebug, 0, "visible after bump"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.buf.String(), "visible after bump") {
		t.Fatalf("expected dynamic LevelVar debug log to pass through, got %q", buf.buf.String())
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

type stringError string

func (e stringError) Error() string { return string(e) }
