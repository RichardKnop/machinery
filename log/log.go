// Package log is used for all logs of machinery. By default, they are written using
// [slog.Default], so they follow the configuration of your application. Use [SetSlog] to
// set another logger for machinery only.
package log

import (
	"context"
	"log/slog"
	"strings"
	"time"
)

// Logger is implemented by custom loggers. The standard library's *log.Logger implements it.
//
// Deprecated: use [SetSlog] with a custom [slog.Handler].
type Logger interface {
	Print(...interface{})
	Printf(string, ...interface{})
	Println(...interface{})

	Fatal(...interface{})
	Fatalf(string, ...interface{})
	Fatalln(...interface{})

	Panic(...interface{})
	Panicf(string, ...interface{})
	Panicln(...interface{})
}

// Loggers of each level.
//
// Deprecated: use log/slog, or [Debug], [Info], [Warn] and [Error].
var (
	// DEBUG ...
	DEBUG Logger = &slogLogger{level: slog.LevelDebug}
	// INFO ...
	INFO Logger = &slogLogger{level: slog.LevelInfo}
	// WARNING ...
	WARNING Logger = &slogLogger{level: slog.LevelWarn}
	// ERROR ...
	ERROR Logger = &slogLogger{level: slog.LevelError}
	// FATAL uses the error level, as slog does not have a higher one
	FATAL Logger = &slogLogger{level: slog.LevelError}
)

// Debug logs a message with attributes, like [slog.Debug]
func Debug(msg string, args ...any) { write(DEBUG, msg, args) }

// Info logs a message with attributes, like [slog.Info]
func Info(msg string, args ...any) { write(INFO, msg, args) }

// Warn logs a message with attributes, like [slog.Warn]
func Warn(msg string, args ...any) { write(WARNING, msg, args) }

// Error logs a message with attributes, like [slog.Error]
func Error(msg string, args ...any) { write(ERROR, msg, args) }

// write has to be called directly by the exported functions, to find the code calling them
func write(l Logger, msg string, args []any) {
	if s, ok := l.(*slogLogger); ok {
		s.writeRecord(4, func() string { return msg }, args...)
		return
	}
	// Custom loggers only support text
	l.Print(formatText(msg, args))
}

// formatText appends attributes to a message as key=value
func formatText(msg string, args []any) string {
	if len(args) == 0 {
		return msg
	}

	var attrs strings.Builder
	handler := slog.NewTextHandler(&attrs, &slog.HandlerOptions{
		Level: slog.LevelDebug,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && (a.Key == slog.LevelKey || a.Key == slog.MessageKey) {
				return slog.Attr{}
			}
			return a
		},
	})
	record := slog.NewRecord(time.Time{}, slog.LevelInfo, "", 0) // a zero time is not written
	record.Add(args...)
	_ = handler.Handle(context.Background(), record)
	return msg + " " + strings.TrimSuffix(attrs.String(), "\n")
}

// SetSlog sets the logger for all log levels, instead of using slog.Default
func SetSlog(l *slog.Logger) {
	DEBUG = &slogLogger{logger: l, level: slog.LevelDebug}
	INFO = &slogLogger{logger: l, level: slog.LevelInfo}
	WARNING = &slogLogger{logger: l, level: slog.LevelWarn}
	ERROR = &slogLogger{logger: l, level: slog.LevelError}
	FATAL = &slogLogger{logger: l, level: slog.LevelError}
}

// Set sets a custom logger for all log levels
//
// Deprecated: use [SetSlog].
func Set(l Logger) {
	DEBUG = l
	INFO = l
	WARNING = l
	ERROR = l
	FATAL = l
}

// SetDebug sets a custom logger for DEBUG level logs
//
// Deprecated: use [SetSlog].
func SetDebug(l Logger) {
	DEBUG = l
}

// SetInfo sets a custom logger for INFO level logs
//
// Deprecated: use [SetSlog].
func SetInfo(l Logger) {
	INFO = l
}

// SetWarning sets a custom logger for WARNING level logs
//
// Deprecated: use [SetSlog].
func SetWarning(l Logger) {
	WARNING = l
}

// SetError sets a custom logger for ERROR level logs
//
// Deprecated: use [SetSlog].
func SetError(l Logger) {
	ERROR = l
}

// SetFatal sets a custom logger for FATAL level logs
//
// Deprecated: use [SetSlog].
func SetFatal(l Logger) {
	FATAL = l
}
