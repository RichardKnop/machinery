package log

import (
	"bytes"
	"encoding/json"
	"errors"
	stdlog "log"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// restore undoes changes to the loggers, which are global, so these tests are not parallel
func restore(t *testing.T) {
	t.Helper()

	d, i, w, e, f, def := DEBUG, INFO, WARNING, ERROR, FATAL, slog.Default()
	t.Cleanup(func() {
		DEBUG, INFO, WARNING, ERROR, FATAL = d, i, w, e, f
		slog.SetDefault(def)
	})
}

type entry struct {
	Level  string `json:"level"`
	Msg    string `json:"msg"`
	App    string `json:"app"`
	Source struct {
		File string `json:"file"`
	} `json:"source"`
}

func newJSONLogger(out *bytes.Buffer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{AddSource: true, Level: level})).With("app", "test")
}

func readEntries(t *testing.T, out *bytes.Buffer) []entry {
	t.Helper()

	var entries []entry
	for decoder := json.NewDecoder(out); decoder.More(); {
		var e entry
		require.NoError(t, decoder.Decode(&e))
		assert.Equal(t, "slog_test.go", filepath.Base(e.Source.File), "source is not the caller")
		e.Source.File = ""
		entries = append(entries, e)
	}
	return entries
}

func logAll() {
	DEBUG.Printf("%d%%", 1)
	INFO.Print("a ", 2)
	WARNING.Println("b", 3)
	ERROR.Printf("c\n")
	FATAL.Print("d")
}

func TestSlog(t *testing.T) {
	for name, set := range map[string]func(*slog.Logger){
		"default": slog.SetDefault, // set after the package was initialized
		"SetSlog": SetSlog,
	} {
		t.Run(name, func(t *testing.T) {
			restore(t)

			var out bytes.Buffer
			set(newJSONLogger(&out, slog.LevelDebug))
			logAll()
			assert.Equal(t, []entry{
				{Level: "DEBUG", Msg: "1%", App: "test"},
				{Level: "INFO", Msg: "a 2", App: "test"},
				{Level: "WARN", Msg: "b 3", App: "test"},
				{Level: "ERROR", Msg: "c", App: "test"},
				{Level: "ERROR", Msg: "d", App: "test"},
			}, readEntries(t, &out))

			set(newJSONLogger(&out, slog.LevelError))
			logAll()
			assert.Len(t, readEntries(t, &out), 2)
		})
	}
}

func TestPanic(t *testing.T) {
	restore(t)

	var out bytes.Buffer
	SetSlog(newJSONLogger(&out, slog.LevelInfo))
	assert.PanicsWithValue(t, "a 1", func() { ERROR.Panic("a ", 1) })
	assert.PanicsWithValue(t, "b 2", func() { ERROR.Panicf("b %d", 2) })
	assert.PanicsWithValue(t, "c 3\n", func() { ERROR.Panicln("c", 3) })
	assert.Len(t, readEntries(t, &out), 3)
}

func TestFatal(t *testing.T) {
	if os.Getenv("MACHINERY_TEST_FATAL") != "" {
		FATAL.Fatalf("exiting %d", 1)
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run", "^TestFatal$")
	cmd.Env = append(os.Environ(), "MACHINERY_TEST_FATAL=1")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	assert.Equal(t, 1, exitErr.ExitCode())
	assert.Contains(t, string(out), "exiting 1")
}

func TestCustomLogger(t *testing.T) {
	restore(t)

	var all, debug, info, warning, errs, fatal bytes.Buffer
	Set(stdlog.New(&all, "", 0))
	logAll()
	assert.Equal(t, "1%\na 2\nb 3\nc\nd\n", all.String())

	SetDebug(stdlog.New(&debug, "", 0))
	SetInfo(stdlog.New(&info, "", 0))
	SetWarning(stdlog.New(&warning, "", 0))
	SetError(stdlog.New(&errs, "", 0))
	SetFatal(stdlog.New(&fatal, "", 0))
	logAll()
	assert.Equal(t, []string{"1%\n", "a 2\n", "b 3\n", "c\n", "d\n"},
		[]string{debug.String(), info.String(), warning.String(), errs.String(), fatal.String()})
}

func TestFunctions(t *testing.T) {
	restore(t)

	logAll := func() {
		Debug("a", "app", "debug")
		Info("b", "app", "info")
		Warn("c", "app", "warn")
		Error("d", "app", "error")
	}

	var out bytes.Buffer
	SetSlog(slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{AddSource: true, Level: slog.LevelDebug})))
	logAll()
	assert.Equal(t, []entry{
		{Level: "DEBUG", Msg: "a", App: "debug"},
		{Level: "INFO", Msg: "b", App: "info"},
		{Level: "WARN", Msg: "c", App: "warn"},
		{Level: "ERROR", Msg: "d", App: "error"},
	}, readEntries(t, &out))

	// Custom loggers get attributes as text
	var custom, warning bytes.Buffer
	Set(stdlog.New(&custom, "", 0))
	SetWarning(stdlog.New(&warning, "", 0))
	logAll()
	Error("e")
	Error("f", "error", errors.New("two words"), slog.Group("g", "msg", 1))
	assert.Equal(t, "a app=debug\nb app=info\nd app=error\ne\nf error=\"two words\" g.msg=1\n", custom.String())
	assert.Equal(t, "c app=warn\n", warning.String())
}
