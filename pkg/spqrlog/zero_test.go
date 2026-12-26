package spqrlog

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func TestNewZeroLogger_DefaultIsJSON(t *testing.T) {
	var buf bytes.Buffer

	logger := NewZeroLogger("", "info", false, false, 0, 0)
	l := logger.Output(&buf)
	l.Info().Msg("test message")

	out := buf.String()

	if !strings.Contains(out, `"level":"info"`) {
		t.Fatalf("expected JSON output with level field, got: %s", out)
	}
	if !strings.Contains(out, `"message":"test message"`) {
		t.Fatalf("expected JSON output with message field, got: %s", out)
	}
}

func TestZeroDefaultLevelIsInfo(t *testing.T) {
	level := Zero.GetLevel()
	if level != zerolog.InfoLevel {
		t.Fatalf("expected default log level to be Info, got: %v", level)
	}
}

func TestTryReloadLoggerKeepsLoggerOnError(t *testing.T) {
	prev := Zero

	err := TryReloadLogger(filepath.Join(t.TempDir(), "missing", "spqr.log"), "info", false, false, 0, 0)
	if err == nil {
		t.Fatal("expected an error for a log file in a missing directory")
	}
	if Zero != prev {
		t.Fatal("expected the logger to stay unchanged")
	}
}
