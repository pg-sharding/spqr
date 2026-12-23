package spqrlog

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/tracelog"
	"github.com/rs/zerolog"
)

type ZeroTraceLogger struct{}

// Log implements [tracelog.Logger].
func (z *ZeroTraceLogger) Log(ctx context.Context, level tracelog.LogLevel, msg string, data map[string]any) {
	logger := FromContext(ctx)
	var event *zerolog.Event
	switch level {
	case tracelog.LogLevelTrace:
		event = logger.Trace()
	case tracelog.LogLevelDebug:
		event = logger.Debug()
	case tracelog.LogLevelInfo:
		event = logger.Info()
	case tracelog.LogLevelWarn:
		event = logger.Warn()
	case tracelog.LogLevelError:
		event = logger.Error()
	case tracelog.LogLevelNone:
		fallthrough
	default:
		return
	}
	event.Str("data", fmt.Sprintf("%s", data)).Msg(msg)
}

var _ tracelog.Logger = &ZeroTraceLogger{}
