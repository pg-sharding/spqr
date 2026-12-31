package planner

import (
	"context"
	"fmt"
	"sync"

	"github.com/pg-sharding/spqr/pkg/models/sequences"
	"github.com/pg-sharding/spqr/qdb"
)

const defaultIDRangeSize uint64 = 1

type IdentityRouterCache interface {
	NextVal(ctx context.Context, sequenceName string) (int64, error)
}

type CachedIDRange struct {
	idRange *qdb.SequenceIdRange
	mu      sync.Mutex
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
	cachedIdentities sync.Map
	defaultRangeSize uint64
	mngr             *sequences.SequenceMgr
}

func NewIdentityRouterCache(defaultRangeSize uint64, mgr *sequences.SequenceMgr) *IdentityRouterCacheImpl {
	var rngSize = defaultIDRangeSize
	if defaultRangeSize > 0 {
		rngSize = defaultRangeSize
	}

	return &IdentityRouterCacheImpl{defaultRangeSize: rngSize, mngr: mgr}
}

func (irc *IdentityRouterCacheImpl) getRangeForSeq(sequenceName string) *CachedIDRange {
	if rng, ok := irc.cachedIdentities.Load(sequenceName); ok {
		return rng.(*CachedIDRange)
	}

	newRng := NewCachedIDRange()
	rng, _ := irc.cachedIdentities.LoadOrStore(sequenceName, &newRng)
	return rng.(*CachedIDRange)
}

func (irc *IdentityRouterCacheImpl) NextVal(ctx context.Context, sequenceName string) (int64, error) {
	rng := irc.getRangeForSeq(sequenceName)
	rng.mu.Lock()
	defer rng.mu.Unlock()
	if nextVal, ok := rng.nextVal(); ok {
		return nextVal, nil
	} else {
		if newRange, err := (*irc.mngr).NextRange(ctx, sequenceName, irc.defaultRangeSize); err != nil {
			return 0, err
		} else {
			rng.idRange = newRange
			if nextVal, ok := rng.nextVal(); ok {
				return nextVal, nil
			}
			return 0, fmt.Errorf("can't get next value from fresh id range! sequence='%s'", sequenceName)
		}
	}
}
