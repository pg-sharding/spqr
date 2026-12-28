package engine

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/catalog"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
)

const (
	CountAgg  = "count"
	MinAgg    = "min"
	MaxAgg    = "max"
	SumAgg    = "sum"
	ExistsAgg = "exists"
)

type AggregateState interface {
	Init(oid int) error

	Aggregate(v []byte) error

	Finalize() any
}

type CountAggregate struct {
	v   int64
	oid int
}

// Aggregate implements [AggregateState].
func (c *CountAggregate) Aggregate(v []byte) error {
	switch c.oid {
	case catalog.INT4OID, catalog.INT8OID: /* #no-spell-check-line */
		n, err := strconv.ParseInt(string(v), 10, 64)
		if err != nil {
			return err
		}
		c.v += n
	}
	return nil
}

// Finalize implements [AggregateState].
func (c *CountAggregate) Finalize() any {
	return c.v
}

// Init implements [AggregateState].
func (c *CountAggregate) Init(oid int) error {
	c.v = 0
	c.oid = oid
	return nil
}

var _ AggregateState = &CountAggregate{}

type ExistsAggregate struct {
	v []byte
}

// Aggregate implements [AggregateState].
func (c *ExistsAggregate) Aggregate(v []byte) error {
	c.v = bytes.Clone(BoolOr(c.v, v))
	return nil
}

// Finalize implements [AggregateState].
func (c *ExistsAggregate) Finalize() any {
	if len(c.v) == 1 && (c.v[0] == 't' || c.v[0] == 1) {
		return "t"
	}
	return "f"
}

// Init implements [AggregateState].
func (c *ExistsAggregate) Init(_ int) error {
	c.v = []byte{'f'}
	return nil
}

var _ AggregateState = &ExistsAggregate{}

type BoolAndAggregate struct {
	v []byte
}

func NewBoolAndAggregate() AggregateState {
	return &BoolAndAggregate{}
}

func (c *BoolAndAggregate) Aggregate(v []byte) error {
	c.v = bytes.Clone(BoolAnd(c.v, v))
	return nil
}

func (c *BoolAndAggregate) Finalize() any {
	if len(c.v) == 1 && (c.v[0] == 't' || c.v[0] == 1) {
		return "t"
	}
	return "f"
}

func (c *BoolAndAggregate) Init(_ int) error {
	c.v = []byte{'t'}
	return nil
}

var _ AggregateState = &BoolAndAggregate{}

type SumAggregate struct {
	oid    int
	seen   bool
	intSum int64
}

func (s *SumAggregate) Init(oid int) error {
	*s = SumAggregate{oid: oid}
	switch oid {
	case catalog.INT4OID, catalog.INT8OID: /* #no-spell-check-line */
		return nil
	default:
		return spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "sum result type %d is not supported", oid)
	}
}

/* XXX: we need a more flexible representation here to support new types */
func (s *SumAggregate) Aggregate(v []byte) error {
	if v == nil {
		return nil
	}
	s.seen = true

	bitSize := 64
	if s.oid == catalog.INT4OID { /* #no-spell-check-line */
		bitSize = 32
	}
	n, err := strconv.ParseInt(string(v), 10, bitSize)
	if err != nil {
		return err
	}
	maxValue := int64(1<<63 - 1)
	minValue := int64(-1 << 63)
	if s.oid == catalog.INT4OID { /* #no-spell-check-line */
		maxValue = 1<<31 - 1
		minValue = -1 << 31
	}
	if (n > 0 && s.intSum > maxValue-n) || (n < 0 && s.intSum < minValue-n) {
		return fmt.Errorf("integer out of range in sum")
	}
	s.intSum += n
	return nil
}

func (s *SumAggregate) Finalize() any {
	if !s.seen {
		return nil
	}
	if s.oid == catalog.INT4OID { /* #no-spell-check-line */
		return int32(s.intSum)
	}
	return s.intSum
}

var _ AggregateState = &SumAggregate{}

type MaxTypeAggregate interface {
	AggregateState
	iMaxAgg()
}

type MaxAggregate struct {
	internal MaxTypeAggregate
	seen     bool
}

func (s *MaxAggregate) Init(oid int) error {
	*s = MaxAggregate{}
	switch oid {
	case catalog.INT4OID, catalog.INT8OID: /* #no-spell-check-line */
		s.internal = &MaxIntAggregate{}
	case catalog.TIMESTAMPOID, catalog.TIMESTAMPTZOID: /* #no-spell-check-line */
		s.internal = &MaxTimestampAggregate{}
	default:
		return spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "max result type %d is not supported", oid)
	}
	return s.internal.Init(oid)
}

/* XXX: we need a more flexible representation here to support new types */
func (s *MaxAggregate) Aggregate(v []byte) error {
	if v == nil {
		return nil
	}
	s.seen = true

	return s.internal.Aggregate(v)
}

func (s *MaxAggregate) Finalize() any {
	if !s.seen {
		return nil
	}
	return s.internal.Finalize()
}

var _ AggregateState = &MaxAggregate{}

type MaxTimestampAggregate struct {
	oid         int
	maxVal      time.Time
	initialized bool
}

// Aggregate implements [MaxTypeAggregate].
func (m *MaxTimestampAggregate) Aggregate(value []byte) error {
	layouts := []string{
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999Z07",
		"2006-01-02 15:04:05.999999999",
	}
	s := string(value)
	for _, layout := range layouts {
		t, err := time.Parse(layout, s)
		if err == nil {
			if !m.initialized {
				m.initialized = true
				m.maxVal = t
			}
			if t.After(m.maxVal) {
				m.maxVal = t
			}
			return nil
		}
	}
	return fmt.Errorf("failed to parse timestamp \"%s\"", value)
}

// Finalize implements [MaxTypeAggregate].
func (m *MaxTimestampAggregate) Finalize() any {
	layout := "2006-01-02 15:04:05.999999999"
	if m.oid == catalog.TIMESTAMPTZOID { /* #no-spell-check-line */
		layout = "2006-01-02 15:04:05.999999999Z07:00"
	}
	return m.maxVal.Format(layout)
}

// Init implements [MaxTypeAggregate].
func (m *MaxTimestampAggregate) Init(oid int) error {
	if oid != catalog.TIMESTAMPOID && oid != catalog.TIMESTAMPTZOID { /* #no-spell-check-line */
		return spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "invalid type %d in MaxTimestampAggregate", oid)
	}
	*m = MaxTimestampAggregate{
		oid:    oid,
		maxVal: time.Time{},
	}
	return nil
}

// Init implements [MaxTypeAggregate].
func (m *MaxTimestampAggregate) iMaxAgg() {}

var _ MaxTypeAggregate = &MaxTimestampAggregate{}

type MaxIntAggregate struct {
	oid         int
	maxValue    int64
	initialized bool
}

// Aggregate implements [MaxTypeAggregate].
func (m *MaxIntAggregate) Aggregate(v []byte) error {
	bitSize := 64
	if m.oid == catalog.INT4OID { /* #no-spell-check-line */
		bitSize = 32
	}
	n, err := strconv.ParseInt(string(v), 10, bitSize)
	if err != nil {
		return err
	}
	if !m.initialized {
		m.initialized = true
		m.maxValue = n
	}
	m.maxValue = max(m.maxValue, n)
	return nil
}

// Finalize implements [MaxTypeAggregate].
func (m *MaxIntAggregate) Finalize() any {
	if m.oid == catalog.INT4OID { /* #no-spell-check-line */
		return int32(m.maxValue)
	}
	return m.maxValue
}

// Init implements [MaxTypeAggregate].
func (m *MaxIntAggregate) Init(oid int) error {
	if oid != catalog.INT4OID && oid != catalog.INT8OID { /* #no-spell-check-line */
		return spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "invalid type %d in MaxIntAggregate", oid)
	}
	*m = MaxIntAggregate{
		oid:      oid,
		maxValue: 0,
	}
	return nil
}

// iMaxAgg implements [MaxTypeAggregate].
func (m *MaxIntAggregate) iMaxAgg() {}

var _ MaxTypeAggregate = &MaxIntAggregate{}

type MinTypeAggregate interface {
	AggregateState
	iMinAgg()
}

type MinAggregate struct {
	internal MinTypeAggregate
	seen     bool
}

func (s *MinAggregate) Init(oid int) error {
	*s = MinAggregate{}
	switch oid {
	case catalog.INT4OID, catalog.INT8OID: /* #no-spell-check-line */
		s.internal = &MinIntAggregate{}
		return nil
	case catalog.TIMESTAMPOID, catalog.TIMESTAMPTZOID: /* #no-spell-check-line */
		s.internal = &MinTimestampAggregate{}
		return nil
	default:
		return spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "min result type %d is not supported", oid)
	}
}

/* XXX: we need a more flexible representation here to support new types */
func (s *MinAggregate) Aggregate(v []byte) error {
	if v == nil {
		return nil
	}
	s.seen = true

	return s.internal.Aggregate(v)
}

func (s *MinAggregate) Finalize() any {
	if !s.seen {
		return nil
	}
	return s.internal.Finalize()
}

var _ AggregateState = &MinAggregate{}

type MinTimestampAggregate struct {
	oid         int
	minVal      time.Time
	initialized bool
}

// Aggregate implements [MinTypeAggregate].
func (m *MinTimestampAggregate) Aggregate(value []byte) error {
	layouts := []string{
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999Z07",
		"2006-01-02 15:04:05.999999999",
	}
	s := string(value)

	for _, layout := range layouts {
		t, err := time.Parse(layout, s)
		if err == nil {
			if !m.initialized {
				m.initialized = true
				m.minVal = t
			}
			if t.Before(m.minVal) {
				m.minVal = t
			}
			return nil
		}
	}
	return fmt.Errorf("failed to parse timestamp \"%s\"", value)
}

// Finalize implements [MinTypeAggregate].
func (m *MinTimestampAggregate) Finalize() any {
	layout := "2006-01-02 15:04:05.999999999"
	if m.oid == catalog.TIMESTAMPTZOID { /* #no-spell-check-line */
		layout = "2006-01-02 15:04:05.999999999Z07:00"
	}
	return m.minVal.Format(layout)
}

// Init implements [MinTypeAggregate].
func (m *MinTimestampAggregate) Init(oid int) error {
	if oid != catalog.TIMESTAMPOID && oid != catalog.TIMESTAMPTZOID { /* #no-spell-check-line */
		return spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "invalid type %d in MinTimestampAggregate", oid)
	}
	*m = MinTimestampAggregate{
		oid:    oid,
		minVal: time.Time{},
	}
	return nil
}

// Init implements [MinTypeAggregate].
func (m *MinTimestampAggregate) iMinAgg() {}

var _ MinTypeAggregate = &MinTimestampAggregate{}

type MinIntAggregate struct {
	oid         int
	minValue    int64
	initialized bool
}

// Aggregate implements [MinTypeAggregate].
func (m *MinIntAggregate) Aggregate(v []byte) error {
	bitSize := 64
	if m.oid == catalog.INT4OID { /* #no-spell-check-line */
		bitSize = 32
	}
	n, err := strconv.ParseInt(string(v), 10, bitSize)
	if err != nil {
		return err
	}
	if !m.initialized {
		m.initialized = true
		m.minValue = n
	}
	m.minValue = min(m.minValue, n)
	return nil
}

// Finalize implements [MinTypeAggregate].
func (m *MinIntAggregate) Finalize() any {
	if m.oid == catalog.INT4OID { /* #no-spell-check-line */
		return int32(m.minValue)
	}
	return m.minValue
}

// Init implements [MinTypeAggregate].
func (m *MinIntAggregate) Init(oid int) error {
	if oid != catalog.INT4OID && oid != catalog.INT8OID { /* #no-spell-check-line */
		return spqrerror.Newf(spqrerror.SPQR_NOT_IMPLEMENTED, "invalid type %d in MinIntAggregate", oid)
	}
	*m = MinIntAggregate{
		oid:      oid,
		minValue: 0,
	}
	return nil
}

// iMinAgg implements [MinTypeAggregate].
func (m *MinIntAggregate) iMinAgg() {}

var _ MinTypeAggregate = &MinIntAggregate{}

func EngineV2AggregateFunction(n string) bool {
	switch strings.ToLower(n) {
	case CountAgg, MaxAgg, MinAgg, SumAgg, ExistsAgg:
		return true
	default:
		return false
	}
}

func CreateAggregate(name string, _ []lyx.Node) (AggregateState, *spqrerror.SpqrError) {
	switch strings.ToLower(name) {
	case CountAgg:
		return &CountAggregate{}, nil
	case ExistsAgg:
		return &ExistsAggregate{}, nil
	case SumAgg:
		return &SumAggregate{}, nil
	case MaxAgg:
		return &MaxAggregate{}, nil
	case MinAgg:
		return &MinAggregate{}, nil
	default:
		return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "not supported aggregate %s", name)
	}
}
