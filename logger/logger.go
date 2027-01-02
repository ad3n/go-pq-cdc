package logger

import (
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
)

var _default Logger
var debugDisabled atomic.Bool

type Logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

var once sync.Once

func InitLogger(l Logger) {
	once.Do(func() {
		_default = l
	})
}

// InitSlog installs the built-in logger with a fixed level if no logger has been installed.
func InitSlog(level slog.Level) {
	once.Do(func() {
		_default = NewSlog(level)
		debugDisabled.Store(level > slog.LevelDebug)
	})
}

// DebugEnabled reports whether callers should build debug arguments.
// Custom loggers always receive debug calls and decide whether to emit them.
func DebugEnabled() bool {
	return !debugDisabled.Load()
}

func Debug(msg string, args ...any) {
	_default.Debug(msg, args...)
}

func Info(msg string, args ...any) {
	_default.Info(msg, args...)
}

func Warn(msg string, args ...any) {
	_default.Warn(msg, args...)
}

func Error(msg string, args ...any) {
	_default.Error(msg, args...)
}

func NewSlog(logLevel slog.Level) Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))
}
