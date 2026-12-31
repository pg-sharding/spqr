package planner

import (
	"sync/atomic"
	"testing"

	"github.com/pg-sharding/spqr/qdb"
)

type benchmarkAtomicIDRange struct {
	next  atomic.Int64
	right int64
}

func (r *benchmarkAtomicIDRange) nextVal() (int64, bool) {
	for {
		current := r.next.Load()
		if current >= r.right {
			return 0, false
		}
		if r.next.CompareAndSwap(current, current+1) {
			return current + 1, true
		}
	}
}

func BenchmarkGetRangeForSeq(b *testing.B) {
	cache := NewIdentityRouterCache(1, nil)
	cache.getRangeForSeq("benchmark_sequence")

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			cache.getRangeForSeq("benchmark_sequence")
		}
	})
}

func BenchmarkCachedIDRangeNextVal(b *testing.B) {
	b.Run("mutex", func(b *testing.B) {
		rng := NewCachedIDRange()
		rng.idRange = &qdb.SequenceIdRange{Left: 1, Right: 1<<62 - 1}

		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				rng.mu.Lock()
				rng.nextVal()
				rng.mu.Unlock()
			}
		})
	})

	b.Run("atomic", func(b *testing.B) {
		rng := &benchmarkAtomicIDRange{right: 1<<62 - 1}

		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				rng.nextVal()
			}
		})
	})
}
