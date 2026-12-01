package logger

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/couchbase/gocbcore/v10"
	"github.com/rs/zerolog"
)

func TestSlog_LevelsAttrsAndFiltering(t *testing.T) {
	var buf bytes.Buffer
	sl := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: LevelTrace}))
	l := NewSlog(sl)

	l.Trace("t-msg", "vbID", uint16(3))
	l.Debug("d-msg", "k", "v")
	l.Info("i-msg", "count", 42)
	l.Warn("w-msg")
	l.Error("e-msg", "error", stringError("dial failed"))

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("expected 5 slog lines, got %d:\n%s", len(lines), buf.String())
	}

	var rec0, rec2, rec4 map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec0); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[2]), &rec2); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[4]), &rec4); err != nil {
		t.Fatal(err)
	}
	if rec0["msg"] != "t-msg" || rec0["vbID"] != float64(3) {
		t.Fatalf("unexpected trace record: %v", rec0)
	}
	if rec2["msg"] != "i-msg" || rec2["level"] != "INFO" || rec2["count"] != float64(42) {
		t.Fatalf("unexpected info record: %v", rec2)
	}
	if rec4["msg"] != "e-msg" || rec4["level"] != "ERROR" || rec4["error"] != "dial failed" {
		t.Fatalf("unexpected error record: %v", rec4)
	}

	// Verify level filtering drops disabled levels.
	buf.Reset()
	warnLogger := NewSlog(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	warnLogger.Trace("drop-t")
	warnLogger.Debug("drop-d")
	warnLogger.Info("drop-i")
	warnLogger.Warn("keep-w")
	if lines := strings.Split(strings.TrimSpace(buf.String()), "\n"); len(lines) != 1 || !strings.Contains(lines[0], "keep-w") {
		t.Fatalf("expected only warn line, got: %s", buf.String())
	}
}

func TestSlog_SetSlogGoCbCoreAndSwitching(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	var buf bytes.Buffer
	SetSlog(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	if !IsCustom() {
		t.Fatal("expected IsCustom()=true after SetSlog")
	}

	Log.Debug("hidden-debug")
	Log.Info("visible-info", "bucket", "orders")
	if !strings.Contains(buf.String(), "visible-info") || strings.Contains(buf.String(), "hidden-debug") {
		t.Fatalf("unexpected slog output: %s", buf.String())
	}

	// gocbcore bridge routes through slog with component=gocbcore and respects level.
	buf.Reset()
	cbLogger := &goCbCoreLogger{}
	cbLogger.setMaxLevel(slogToCore(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))))
	_ = cbLogger.Log(gocbcore.LogDebug, 0, "filtered %d", 1)
	if buf.Len() != 0 {
		t.Fatalf("expected debug gocbcore log filtered, got %q", buf.String())
	}
	_ = cbLogger.Log(gocbcore.LogWarn, 0, "kv retry %d", 2)
	if !strings.Contains(buf.String(), "kv retry 2") || !strings.Contains(buf.String(), `"component":"gocbcore"`) {
		t.Fatalf("unexpected gocbcore slog output: %q", buf.String())
	}

	// Nil logger falls back to slog.Default() cleanly without panicking.
	SetSlog(nil)
	if !IsCustom() {
		t.Fatal("expected IsCustom()=true after SetSlog(nil)")
	}
	_ = NewSlog(nil)

	// Switching back to zerolog clears slog backend cleanly.
	var zBuf bytes.Buffer
	Set(newZerolog(&zBuf, zerolog.InfoLevel))
	Log.Info("back-to-zerolog")
	if !strings.Contains(zBuf.String(), "back-to-zerolog") {
		t.Fatalf("expected zerolog output after Set, got %q", zBuf.String())
	}
}

func TestParseSlogLevelAndMappings(t *testing.T) {
	cases := []struct {
		in      string
		want    slog.Level
		wantErr bool
	}{
		{"error", slog.LevelError, false},
		{"WARN", slog.LevelWarn, false},
		{"warning", slog.LevelWarn, false},
		{"", slog.LevelInfo, false},
		{"info", slog.LevelInfo, false},
		{"debug", slog.LevelDebug, false},
		{"trace", LevelTrace, false},
		{"unknown", 0, true},
	}
	for _, tc := range cases {
		got, err := ParseSlogLevel(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("ParseSlogLevel(%q) err=%v wantErr=%v", tc.in, err, tc.wantErr)
		}
		if !tc.wantErr && got != tc.want {
			t.Errorf("ParseSlogLevel(%q) = %v, want %v", tc.in, got, tc.want)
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
}

func TestLogger_ConcurrentSetSlogAndLog(t *testing.T) {
	t.Cleanup(func() {
		InitDefaultLogger(INFO)
	})

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				Log.Info("concurrent slog", "k", "v")
				_ = IsCustom()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 20 {
			if i%2 == 0 {
				SetSlog(slog.New(slog.NewTextHandler(&syncBuffer{}, nil)))
			} else {
				Set(newZerolog(&syncBuffer{}, zerolog.InfoLevel))
			}
		}
	}()
	wg.Wait()
}
