package logger

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/couchbase/gocbcore/v10"
)

// LevelTrace is the custom slog level corresponding to go-dcp's trace verbosity
// (4 below slog.LevelDebug, following log/slog's level spacing convention).
const LevelTrace = slog.LevelDebug - 4

// NewSlog creates a standalone Logger backed by the standard library *slog.Logger.
// If l is nil, slog.Default() is used.
func NewSlog(l *slog.Logger) *Logger {
	if l == nil {
		l = slog.Default()
	}
	return &Logger{s: l, custom: true}
}

// SetSlog configures go-dcp's global logger (and the underlying gocbcore logger)
// to emit structured logs through the provided standard library *slog.Logger.
// If l is nil, slog.Default() is used.
func SetSlog(l *slog.Logger) {
	if l == nil {
		l = slog.Default()
	}
	Log.mu.Lock()
	Log.s = l
	Log.custom = true
	Log.mu.Unlock()
	syncGoCbCoreLoggerLevel(slogToCore(l))
}

// ParseSlogLevel converts a go-dcp log level string ("error", "warn", "warning",
// "info", "debug", "trace") into its corresponding slog.Level.
func ParseSlogLevel(level string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case ERROR:
		return slog.LevelError, nil
	case WARN, "warning":
		return slog.LevelWarn, nil
	case "", INFO:
		return slog.LevelInfo, nil
	case DEBUG:
		return slog.LevelDebug, nil
	case TRACE:
		return LevelTrace, nil
	default:
		return 0, errors.New("unknown log level: " + level)
	}
}

func slogToCore(l *slog.Logger) gocbcore.LogLevel {
	ctx := context.Background()
	switch {
	case l.Enabled(ctx, LevelTrace):
		return gocbcore.LogMaxVerbosity
	case l.Enabled(ctx, slog.LevelDebug):
		return gocbcore.LogDebug
	case l.Enabled(ctx, slog.LevelInfo):
		return gocbcore.LogInfo
	case l.Enabled(ctx, slog.LevelWarn):
		return gocbcore.LogWarn
	case l.Enabled(ctx, slog.LevelError):
		return gocbcore.LogError
	default:
		return gocbcore.LogLevel(-1)
	}
}

func coreToSlogLevel(level gocbcore.LogLevel) slog.Level {
	switch level {
	case gocbcore.LogError:
		return slog.LevelError
	case gocbcore.LogWarn:
		return slog.LevelWarn
	case gocbcore.LogInfo:
		return slog.LevelInfo
	case gocbcore.LogDebug:
		return slog.LevelDebug
	case gocbcore.LogTrace, gocbcore.LogSched, gocbcore.LogMaxVerbosity:
		return LevelTrace
	default:
		return LevelTrace
	}
}

func writeSlog(s *slog.Logger, level slog.Level, msg string, args []any) {
	ctx := context.Background()
	if !s.Enabled(ctx, level) {
		return
	}
	s.Log(ctx, level, msg, args...)
}
