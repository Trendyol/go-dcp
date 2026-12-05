package logger

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/couchbase/gocbcore/v10"
)

const (
	ERROR = "error"
	WARN  = "warn"
	INFO  = "info"
	DEBUG = "debug"
	TRACE = "trace"

	// LevelTrace is the custom slog level corresponding to go-dcp's trace verbosity
	// (4 below slog.LevelDebug, following log/slog's level spacing convention).
	LevelTrace = slog.LevelDebug - 4
)

type Logger struct {
	s        atomic.Pointer[slog.Logger]
	mu       sync.RWMutex
	custom   bool
	explicit bool
}

var Log = newDefaultLogger()

func newDefaultLogger() *Logger {
	l := &Logger{}
	l.s.Store(newDefaultSlog(os.Stdout, slog.LevelInfo))
	return l
}

func init() {
	gocbcoreLoggerInst.setMaxLevel(gocbcore.LogInfo)
	ensureGoCbCoreLoggerRegistered()
}

func replaceTraceLevel(_ []string, a slog.Attr) slog.Attr {
	if a.Key == slog.LevelKey {
		if lvl, ok := a.Value.Any().(slog.Level); ok && lvl == LevelTrace {
			a.Value = slog.StringValue("TRACE")
		}
	}
	return a
}

func newDefaultSlog(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: replaceTraceLevel,
	}))
}

// New creates a standalone Logger backed by the standard library *slog.Logger.
// If l is nil, slog.Default() is used.
func New(l *slog.Logger) *Logger {
	if l == nil {
		l = slog.Default()
	}
	out := &Logger{custom: true}
	out.s.Store(l)
	return out
}

func (l *Logger) getBackend() *slog.Logger {
	s := l.s.Load()
	if s == nil {
		return slog.Default()
	}
	return s
}

func (l *Logger) write(level slog.Level, msg string, args []any) {
	s := l.getBackend()
	ctx := context.Background()
	if !s.Enabled(ctx, level) {
		return
	}
	s.Log(ctx, level, msg, args...)
}

func (l *Logger) Trace(msg string, args ...any) {
	l.write(LevelTrace, msg, args)
}

func (l *Logger) Debug(msg string, args ...any) {
	l.write(slog.LevelDebug, msg, args)
}

func (l *Logger) Info(msg string, args ...any) {
	l.write(slog.LevelInfo, msg, args)
}

func (l *Logger) Warn(msg string, args ...any) {
	l.write(slog.LevelWarn, msg, args)
}

func (l *Logger) Error(msg string, args ...any) {
	l.write(slog.LevelError, msg, args)
}

func IsCustom() bool {
	Log.mu.RLock()
	custom := Log.custom
	Log.mu.RUnlock()
	return custom
}

var (
	gocbcoreLoggerOnce sync.Once
	gocbcoreLoggerInst = &goCbCoreLogger{}
)

func ensureGoCbCoreLoggerRegistered() {
	gocbcoreLoggerOnce.Do(func() {
		gocbcore.SetLogger(gocbcoreLoggerInst)
	})
}

// Set configures go-dcp's global logger (and the underlying gocbcore logger)
// to emit structured logs through the provided standard library *slog.Logger.
// If l is nil, slog.Default() is used.
func Set(l *slog.Logger) {
	if l == nil {
		l = slog.Default()
	}
	coreLevel := slogToCore(l)
	Log.mu.Lock()
	Log.s.Store(l)
	Log.custom = true
	Log.explicit = true
	gocbcoreLoggerInst.setMaxLevel(coreLevel)
	gocbcoreLoggerInst.dynamic.Store(true)
	Log.mu.Unlock()
	ensureGoCbCoreLoggerRegistered()
}

func InitDefaultLogger(logLevel string) {
	level, err := ParseLevel(logLevel)
	if err != nil {
		Log.Error("error while logger parse level", "error", err, "level", logLevel)
		panic(err)
	}

	s := newDefaultSlog(os.Stdout, level)
	coreLevel := slogToCore(s)
	Log.mu.Lock()
	Log.s.Store(s)
	Log.custom = false
	Log.explicit = true
	gocbcoreLoggerInst.setMaxLevel(coreLevel)
	gocbcoreLoggerInst.dynamic.Store(false)
	Log.mu.Unlock()
	ensureGoCbCoreLoggerRegistered()
}

// InitDefaultLoggerIfNotCustom initializes the default logger atomically only
// if no custom *slog.Logger has been installed via Set.
func InitDefaultLoggerIfNotCustom(logLevel string) {
	level, err := ParseLevel(logLevel)
	if err != nil {
		return
	}

	s := newDefaultSlog(os.Stdout, level)
	coreLevel := slogToCore(s)
	Log.mu.Lock()
	if Log.custom {
		Log.mu.Unlock()
		return
	}
	Log.s.Store(s)
	Log.explicit = true
	gocbcoreLoggerInst.setMaxLevel(coreLevel)
	gocbcoreLoggerInst.dynamic.Store(false)
	Log.mu.Unlock()
	ensureGoCbCoreLoggerRegistered()
}

// InitDefaultLoggerIfUnset initializes the default logger only if no custom or
// explicit default log level has been configured yet.
func InitDefaultLoggerIfUnset(logLevel string) {
	level, err := ParseLevel(logLevel)
	if err != nil {
		return
	}
	s := newDefaultSlog(os.Stdout, level)
	coreLevel := slogToCore(s)
	Log.mu.Lock()
	if Log.custom || Log.explicit {
		Log.mu.Unlock()
		return
	}
	Log.s.Store(s)
	gocbcoreLoggerInst.setMaxLevel(coreLevel)
	gocbcoreLoggerInst.dynamic.Store(false)
	Log.mu.Unlock()
	ensureGoCbCoreLoggerRegistered()
}

// ParseLevel converts a go-dcp log level string ("error", "warn", "warning",
// "info", "debug", "trace") into its corresponding slog.Level.
func ParseLevel(level string) (slog.Level, error) {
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

type goCbCoreLogger struct {
	maxLevel atomic.Int32
	dynamic  atomic.Bool
}

func (l *goCbCoreLogger) setMaxLevel(level gocbcore.LogLevel) {
	l.maxLevel.Store(int32(level))
}

func (l *goCbCoreLogger) Log(level gocbcore.LogLevel, _ int, format string, v ...any) error {
	if !l.dynamic.Load() && int32(level) > l.maxLevel.Load() {
		return nil
	}

	s := Log.getBackend()
	sLevel := coreToSlogLevel(level)
	ctx := context.Background()
	if !s.Enabled(ctx, sLevel) {
		return nil
	}
	s.Log(ctx, sLevel, fmt.Sprintf(format, v...), "component", "gocbcore")
	return nil
}
