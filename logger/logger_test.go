package logger

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10"
	"github.com/rs/zerolog"
)

func TestJSONShape(t *testing.T) {
	var buf bytes.Buffer
	l := &Logger{z: newZerolog(&buf, zerolog.InfoLevel)}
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
	if rec["message"] != "connected" || rec["level"] != INFO {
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
	l := &Logger{z: newZerolog(&buf, zerolog.TraceLevel)}
	l.Trace("t", "vbID", uint16(3))
	l.Debug("d")
	l.Info("i")
	l.Warn("w")
	l.Error("e", "error", stringError("dial failed"))

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("got %d lines: %s", len(lines), buf.String())
	}

	wantLevels := []string{TRACE, DEBUG, INFO, WARN, ERROR}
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
		want    zerolog.Level
		wantErr bool
	}{
		{"error", zerolog.ErrorLevel, false},
		{" WARN ", zerolog.WarnLevel, false},
		{"warning", zerolog.WarnLevel, false},
		{"", zerolog.InfoLevel, false},
		{"info", zerolog.InfoLevel, false},
		{"debug", zerolog.DebugLevel, false},
		{"trace", zerolog.TraceLevel, false},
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

func TestFieldTypesAndEdgeCases(t *testing.T) {
	var buf bytes.Buffer
	l := &Logger{z: newZerolog(&buf, zerolog.InfoLevel)}

	now := time.Unix(1700000000, 0).UTC()
	l.Info(
		"all-types",
		"err", stringError("boom"),
		"str", "v",
		"bool", true,
		"int", int(-1),
		"int8", int8(-2),
		"int16", int16(-3),
		"int32", int32(-4),
		"int64", int64(-5),
		"uint", uint(1),
		"uint8", uint8(2),
		"uint16", uint16(3),
		"uint32", uint32(4),
		"uint64", uint64(5),
		"f32", float32(1.5),
		"f64", float64(2.5),
		"dur", 250*time.Millisecond,
		"tm", now,
		"stringer", sampleStringer("hello"),
		"iface", map[string]int{"a": 1},
		123, "bad-key-val",
		"dangling",
	)

	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
		t.Fatal(err)
	}
	if rec["err"] != "boom" || rec["str"] != "v" || rec["bool"] != true ||
		rec["stringer"] != "hello" || rec["invalidValue"] != "bad-key-val" ||
		rec["args"] != "dangling" {
		t.Fatalf("unexpected fields: %v", rec)
	}
}

func TestSetAndInitDefaultLogger(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	var buf bytes.Buffer
	Set(newZerolog(&buf, zerolog.DebugLevel))
	if !IsCustom() {
		t.Fatal("expected IsCustom() to be true after Set")
	}

	Log.Debug("custom-msg")
	if !strings.Contains(buf.String(), "custom-msg") {
		t.Fatalf("expected custom logger output, got %q", buf.String())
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

func TestZeroToCoreAndGoCbCoreLogger(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	levelCases := []struct {
		in   zerolog.Level
		want gocbcore.LogLevel
	}{
		{zerolog.TraceLevel, gocbcore.LogMaxVerbosity},
		{zerolog.DebugLevel, gocbcore.LogDebug},
		{zerolog.InfoLevel, gocbcore.LogInfo},
		{zerolog.WarnLevel, gocbcore.LogWarn},
		{zerolog.ErrorLevel, gocbcore.LogError},
		{zerolog.FatalLevel, gocbcore.LogError},
		{zerolog.PanicLevel, gocbcore.LogError},
		{zerolog.NoLevel, gocbcore.LogLevel(-1)},
		{zerolog.Disabled, gocbcore.LogLevel(-1)},
		{zerolog.Level(99), gocbcore.LogError},
	}
	for _, tc := range levelCases {
		if got := zeroToCore(tc.in); got != tc.want {
			t.Errorf("zeroToCore(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}

	var buf bytes.Buffer
	Set(newZerolog(&buf, zerolog.TraceLevel))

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
	if !strings.Contains(buf.String(), "hello cb") || !strings.Contains(buf.String(), "gocbcore") {
		t.Fatalf("unexpected gocbcore log output: %q", buf.String())
	}

	buf.Reset()
	cbLoggerAll := &goCbCoreLogger{}
	cbLoggerAll.setMaxLevel(gocbcore.LogLevel(100))
	if err := cbLoggerAll.Log(gocbcore.LogLevel(99), 0, "unknown level"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "unknown level") {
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
			Set(newZerolog(&syncBuffer{}, zerolog.DebugLevel))
		}
	}()

	wg.Wait()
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
