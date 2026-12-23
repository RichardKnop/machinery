package log

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"strings"
	"time"
)

// slogLogger writes logs of one level using slog
type slogLogger struct {
	logger *slog.Logger // slog.Default is used if nil
	level  slog.Level
}

// write has to be called directly by the exported methods, to find the code calling them
func (l *slogLogger) write(message func() string) {
	l.writeRecord(4, message)
}

// writeRecord skips a number of stack frames to find the source, starting with runtime.Callers
func (l *slogLogger) writeRecord(skip int, message func() string, args ...any) {
	logger := l.logger
	if logger == nil {
		logger = slog.Default()
	}

	ctx := context.Background()
	if !logger.Enabled(ctx, l.level) {
		return
	}

	var pcs [1]uintptr
	runtime.Callers(skip, pcs[:])
	record := slog.NewRecord(time.Now(), l.level, strings.TrimSuffix(message(), "\n"), pcs[0])
	record.Add(args...)
	_ = logger.Handler().Handle(ctx, record)
}

func (l *slogLogger) Print(v ...interface{}) {
	l.write(func() string { return fmt.Sprint(v...) })
}

func (l *slogLogger) Printf(format string, v ...interface{}) {
	l.write(func() string { return fmt.Sprintf(format, v...) })
}

func (l *slogLogger) Println(v ...interface{}) {
	l.write(func() string { return fmt.Sprintln(v...) })
}

func (l *slogLogger) Fatal(v ...interface{}) {
	l.write(func() string { return fmt.Sprint(v...) })
	os.Exit(1)
}

func (l *slogLogger) Fatalf(format string, v ...interface{}) {
	l.write(func() string { return fmt.Sprintf(format, v...) })
	os.Exit(1)
}

func (l *slogLogger) Fatalln(v ...interface{}) {
	l.write(func() string { return fmt.Sprintln(v...) })
	os.Exit(1)
}

func (l *slogLogger) Panic(v ...interface{}) {
	l.write(func() string { return fmt.Sprint(v...) })
	panic(fmt.Sprint(v...))
}

func (l *slogLogger) Panicf(format string, v ...interface{}) {
	l.write(func() string { return fmt.Sprintf(format, v...) })
	panic(fmt.Sprintf(format, v...))
}

func (l *slogLogger) Panicln(v ...interface{}) {
	l.write(func() string { return fmt.Sprintln(v...) })
	panic(fmt.Sprintln(v...))
}
