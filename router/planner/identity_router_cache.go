package planner

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/pg-sharding/spqr/pkg/models/sequences"
	"github.com/pg-sharding/spqr/qdb"
)

const defaultIDRangeSize uint64 = 1

type IdentityRouterCache interface {
	NextVal(ctx context.Context, sequenceName string) (int64, error)
}

type CachedIDRange struct {
	idRange        *qdb.SequenceIdRange
	valuesIssued   uint64
	rangeFetches   uint64
	rangeFetchTime time.Duration
	mu             sync.Mutex
}

func NewCachedIDRange() CachedIDRange {
	return CachedIDRange{mu: sync.Mutex{}}
}

func (cir *CachedIDRange) nextVal() (int64, bool) {
	if cir.idRange == nil {
		return 0, false
	}
	if cir.idRange.Left < cir.idRange.Right {
		res := cir.idRange.Left
		cir.idRange.Left++
		return res, true
	} else if cir.idRange.Left == cir.idRange.Right {
		res := cir.idRange.Left
		cir.idRange = nil //the range is over
		return res, true
	}
	return 0, false

}

type IdentityRouterCacheImpl struct {
	cachedIdentities map[string]*CachedIDRange
	defaultRangeSize uint64
	mu               sync.Mutex
	mngr             *sequences.SequenceMgr
}

func NewIdentityRouterCache(defaultRangeSize uint64, mgr *sequences.SequenceMgr) *IdentityRouterCacheImpl {
	var rngSize = defaultIDRangeSize
	if defaultRangeSize > 0 {
		rngSize = defaultRangeSize
	}

	return &IdentityRouterCacheImpl{defaultRangeSize: rngSize,
		cachedIdentities: make(map[string]*CachedIDRange, 0),
		mu:               sync.Mutex{},
		mngr:             mgr,
	}
}

func (irc *IdentityRouterCacheImpl) getRangeForSeq(sequenceName string) *CachedIDRange {
	irc.mu.Lock()
	defer irc.mu.Unlock()
	if _, ok := irc.cachedIdentities[sequenceName]; !ok {
		newRng := NewCachedIDRange()
		irc.cachedIdentities[sequenceName] = &newRng
	}
	return irc.cachedIdentities[sequenceName]
}

func (irc *IdentityRouterCacheImpl) NextVal(ctx context.Context, sequenceName string) (int64, error) {
	rng := irc.getRangeForSeq(sequenceName)
	rng.mu.Lock()
	defer rng.mu.Unlock()
	if nextVal, ok := rng.nextVal(); ok {
		rng.valuesIssued++
		return nextVal, nil
	} else {
		startedAt := time.Now()
		if newRange, err := (*irc.mngr).NextRange(ctx, sequenceName, irc.defaultRangeSize); err != nil {
			rng.rangeFetches++
			rng.rangeFetchTime += time.Since(startedAt)
			return 0, err
		} else {
			rng.rangeFetches++
			rng.rangeFetchTime += time.Since(startedAt)
			rng.idRange = newRange
			if nextVal, ok := rng.nextVal(); ok {
				rng.valuesIssued++
				return nextVal, nil
			}
			return 0, fmt.Errorf("can't get next value from fresh id range! sequence='%s'", sequenceName)
		}
	}
}

func (irc *IdentityRouterCacheImpl) SequenceStats() []sequences.RouterSequenceStats {
	irc.mu.Lock()
	ranges := make(map[string]*CachedIDRange, len(irc.cachedIdentities))
	for name, rng := range irc.cachedIdentities {
		ranges[name] = rng
	}
	irc.mu.Unlock()

	stats := make([]sequences.RouterSequenceStats, 0, len(ranges))
	for name, rng := range ranges {
		rng.mu.Lock()
		stats = append(stats, sequences.RouterSequenceStats{
			SequenceName:   name,
			ValuesIssued:   rng.valuesIssued,
			RangeFetches:   rng.rangeFetches,
			RangeFetchTime: rng.rangeFetchTime,
		})
		rng.mu.Unlock()
	}

	sort.Slice(stats, func(i, j int) bool {
		return stats[i].SequenceName < stats[j].SequenceName
	})
	return stats
}
