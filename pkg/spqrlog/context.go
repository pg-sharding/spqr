package spqrlog

import (
	"context"

	"github.com/rs/zerolog"
)

func ForClient(cl any) *zerolog.Logger {
	if c, ok := cl.(interface{ Logger() *zerolog.Logger }); ok {
		return c.Logger()
	}
	return Zero
}

var disabled = zerolog.Nop()

type skipLogKey struct{}

func WithClient(ctx context.Context, cl any) context.Context {
	if ForClient(cl) == &disabled {
		return context.WithValue(ctx, skipLogKey{}, true)
	}
	return ctx
}

func FromContext(ctx context.Context) *zerolog.Logger {
	if ctx != nil && ctx.Value(skipLogKey{}) != nil {
		return &disabled
	}
	return Zero
}
