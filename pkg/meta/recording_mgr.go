package meta

import (
	"sync"

	mtran "github.com/pg-sharding/spqr/pkg/models/transaction"
)

// The per-method wrappers are generated into recording_mgr_gen.go from
// the //meta:write markers; regenerate with `make recordingmgrgen`.
type RecordingEntityMgr struct {
	EntityMgr

	mu       sync.Mutex
	xrecords []*mtran.XRecord
}

var _ EntityMgr = &RecordingEntityMgr{}

func NewRecordingEntityMgr(mgr EntityMgr) *RecordingEntityMgr {
	return &RecordingEntityMgr{
		EntityMgr: mgr,
		xrecords:  make([]*mtran.XRecord, 0),
	}
}

func (r *RecordingEntityMgr) XRecords() []*mtran.XRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.xrecords
}

func (r *RecordingEntityMgr) appendXRecord(methodName string, args ...any) error {
	xrec, err := MakeXRecord(methodName, args...)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.xrecords = append(r.xrecords, xrec)
	return nil
}
