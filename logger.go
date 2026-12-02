package idgen

import (
	"log"
	"os"
)

// Logger is the minimal logging surface used by the generator. Implementations
// must be safe for concurrent use. Log records may mention node numbers,
// offsets and rollback magnitudes; they must never contain an instance token,
// and this package never passes one to a Logger.
type Logger interface {
	Printf(format string, args ...any)
}

type discardLogger struct{}

func (discardLogger) Printf(string, ...any) {}

// DiscardLogger returns a Logger that drops every record.
func DiscardLogger() Logger { return discardLogger{} }

// stdLogger adapts the standard library logger.
type stdLogger struct{ l *log.Logger }

func (s stdLogger) Printf(format string, args ...any) { s.l.Printf(format, args...) }

// StdLogger wraps a standard log.Logger. Passing nil uses log.Default().
func StdLogger(l *log.Logger) Logger {
	if l == nil {
		l = log.New(os.Stderr, "idgen: ", log.LstdFlags)
	}
	return stdLogger{l: l}
}
