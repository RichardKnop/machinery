// Package log is used for all logs of machinery. By default, they are written using
// [slog.Default], so they follow the configuration of your application.
package log

import (
	"log/slog"
)

// Logger is implemented by custom loggers. The standard library's *log.Logger implements it.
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

// SetSlog sets the logger for all log levels, instead of using slog.Default
func SetSlog(l *slog.Logger) {
	DEBUG = &slogLogger{logger: l, level: slog.LevelDebug}
	INFO = &slogLogger{logger: l, level: slog.LevelInfo}
	WARNING = &slogLogger{logger: l, level: slog.LevelWarn}
	ERROR = &slogLogger{logger: l, level: slog.LevelError}
	FATAL = &slogLogger{logger: l, level: slog.LevelError}
}

// Set sets a custom logger for all log levels
func Set(l Logger) {
	DEBUG = l
	INFO = l
	WARNING = l
	ERROR = l
	FATAL = l
}

// SetDebug sets a custom logger for DEBUG level logs
func SetDebug(l Logger) {
	DEBUG = l
}

// SetInfo sets a custom logger for INFO level logs
func SetInfo(l Logger) {
	INFO = l
}

// SetWarning sets a custom logger for WARNING level logs
func SetWarning(l Logger) {
	WARNING = l
}

// SetError sets a custom logger for ERROR level logs
func SetError(l Logger) {
	ERROR = l
}

// SetFatal sets a custom logger for FATAL level logs
func SetFatal(l Logger) {
	FATAL = l
}
