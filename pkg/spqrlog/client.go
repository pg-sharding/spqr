package spqrlog

import (
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"

	"github.com/rs/zerolog"
)

var skipRate atomic.Uint64

func SetLogSamplingRate(percent float64) {
	skipRate.Store(math.Float64bits(100 - percent))
}

type ClientLog struct {
	skipped atomic.Bool
}

func (l *ClientLog) Sample() {
	rate := math.Float64frombits(skipRate.Load())
	l.skipped.Store(rate == 100 || (rate > 0 && rand.Float64()*100 < rate))
}

func (l *ClientLog) Logger() *zerolog.Logger {
	if l != nil && l.skipped.Load() {
		return &disabled
	}
	return Zero
}

// Look up the owner's decision at checkout. Pinned connections keep the
// pointer across transactions so they see the next sampling decision too.
var clientLogs sync.Map

func (l *ClientLog) RegisterClientLog(id uint) func() {
	clientLogs.Store(id, l)
	return func() { clientLogs.Delete(id) }
}

func ClientLogByID(id uint) *ClientLog {
	if id == 0 {
		return nil
	}
	v, _ := clientLogs.Load(id)
	l, _ := v.(*ClientLog)
	return l
}
