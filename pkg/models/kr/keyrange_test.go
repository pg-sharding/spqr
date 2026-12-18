package kr_test

import (
	"encoding/binary"
	"testing"

	"github.com/pg-sharding/spqr/pkg/models/distributions"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/stretchr/testify/assert"
)

// TestGetKRCondition is a unit test function that tests the behavior of the GetKRCondition function.
// It verifies that the generated condition string matches the expected result for different test cases.
// The test cases include various combinations of distributions, distributed relations, key ranges, upper bounds, and prefixes.
// The function uses the assert package to compare the generated condition with the expected result.
func TestGetKRCondition(t *testing.T) {
	assert := assert.New(t)

	for i, c := range []struct {
		ds         *distributions.Distribution
		rel        *distributions.DistributedRelation
		krg        *kr.KeyRange
		upperBound kr.KeyRangeBound
		prefix     string
		expected   string
		err        error
	}{
		{
			ds: &distributions.Distribution{ColTypes: []string{"integer"}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{Column: "col1", HashFunction: "ident"},
				},
			},
			krg:        &kr.KeyRange{ID: "kr1", LowerBound: []any{0}, ColumnTypes: []string{"integer"}},
			upperBound: []any{10},
			prefix:     "",
			expected:   "col1 >= 0 AND col1 < 10",
			err:        nil,
		},
		// prefix
		{
			ds: &distributions.Distribution{ColTypes: []string{"integer"}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{Column: "col1", HashFunction: "ident"},
				},
			},
			krg: &kr.KeyRange{ID: "kr1", LowerBound: []any{
				0,
			},
				ColumnTypes: []string{"integer"},
			},
			upperBound: []any{10},
			prefix:     "rel",
			expected:   "rel.col1 >= 0 AND rel.col1 < 10",
			err:        nil,
		},
		// no upper bound
		{
			ds: &distributions.Distribution{ColTypes: []string{"integer"}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{Column: "col1", HashFunction: "ident"},
				},
			},
			krg:        &kr.KeyRange{ID: "kr1", LowerBound: []any{0}, ColumnTypes: []string{"integer"}},
			upperBound: nil,
			prefix:     "",
			expected:   "col1 >= 0",
			err:        nil,
		},
		// string columns
		{
			ds: &distributions.Distribution{ColTypes: []string{"varchar"}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{Column: "col1", HashFunction: "ident"},
				},
			},
			krg:        &kr.KeyRange{ID: "kr1", LowerBound: []any{"a"}, ColumnTypes: []string{"varchar"}},
			upperBound: []any{"b"},
			prefix:     "",
			expected:   "col1 >= 'a' AND col1 < 'b'",
			err:        nil,
		},
		// city hashed column
		{
			ds: &distributions.Distribution{ColTypes: []string{"varchar"}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{Column: "col1", HashFunction: "city"},
				},
			},
			krg:        &kr.KeyRange{ID: "kr1", LowerBound: []any{0}, ColumnTypes: []string{"varchar hashed"}},
			upperBound: []any{1000},
			prefix:     "",
			expected:   "spqrhash_city32(col1) >= 0 AND spqrhash_city32(col1) < 1000",
			err:        nil,
		},
		// murmur hashed column
		{
			ds: &distributions.Distribution{ColTypes: []string{"varchar"}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{Column: "col1", HashFunction: "murmur"},
				},
			},
			krg:        &kr.KeyRange{ID: "kr1", LowerBound: []any{0}, ColumnTypes: []string{"varchar hashed"}},
			upperBound: []any{1000},
			prefix:     "",
			expected:   "spqrhash_murmur3(col1) >= 0 AND spqrhash_murmur3(col1) < 1000",
			err:        nil,
		},
		// incorrect hash
		{
			ds: &distributions.Distribution{ColTypes: []string{"varchar"}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{Column: "col1", HashFunction: "nonexistent"},
				},
			},
			krg:        &kr.KeyRange{ID: "kr1", LowerBound: []any{"a"}, ColumnTypes: []string{"varchar"}},
			upperBound: []any{"b"},
			prefix:     "",
			expected:   "",
			err:        spqrerror.New(spqrerror.SPQR_KEYRANGE_ERROR, "invalid hash function \"nonexistent\""),
		},
		// expression routing, murmur hash
		{
			ds: &distributions.Distribution{ColTypes: []string{qdb.ColumnTypeInteger}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{HashFunction: "murmur", Expr: distributions.RoutingExpr{ColRefs: []distributions.TypedColRef{{ColName: "a"}, {ColName: "b"}}}},
				},
			},
			krg:        &kr.KeyRange{ID: "kr1", LowerBound: []any{0}, ColumnTypes: []string{qdb.ColumnTypeInteger}},
			upperBound: []any{1000},
			prefix:     "",
			expected:   "spqrhash_murmur3(ARRAY[spqrhash_murmur3(a), spqrhash_murmur3(b)]) >= 0 AND spqrhash_murmur3(ARRAY[spqrhash_murmur3(a), spqrhash_murmur3(b)]) < 1000",
			err:        nil,
		},
		// expression routing, city hash
		{
			ds: &distributions.Distribution{ColTypes: []string{qdb.ColumnTypeInteger}},
			rel: &distributions.DistributedRelation{
				Relation: &rfqn.RelationFQN{
					RelationName: "rel",
				},
				DistributionKey: []distributions.DistributionKeyEntry{
					{HashFunction: "city", Expr: distributions.RoutingExpr{ColRefs: []distributions.TypedColRef{{ColName: "a"}, {ColName: "b"}}}},
				},
			},
			krg:        &kr.KeyRange{ID: "kr1", LowerBound: []any{0}, ColumnTypes: []string{qdb.ColumnTypeInteger}},
			upperBound: []any{1000},
			prefix:     "",
			expected:   "spqrhash_city32(ARRAY[spqrhash_city32(a), spqrhash_city32(b)]) >= 0 AND spqrhash_city32(ARRAY[spqrhash_city32(a), spqrhash_city32(b)]) < 1000",
			err:        nil,
		},
	} {
		cond, err := kr.GetKRCondition(c.rel, c.krg, c.upperBound, c.prefix)
		if c.err != nil {
			assert.EqualError(err, c.err.Error())
		} else {
			assert.NoError(err)
		}
		assert.Equal(
			c.expected,
			cond,
			"test case %d", i,
		)
	}
}

func TestCmpRangesLess_UInteger(t *testing.T) {
	tests := []struct {
		name   string
		bound  kr.KeyRangeBound
		key    kr.KeyRangeBound
		types  []string
		expect bool
	}{
		{
			name:   "uint64: bound < key",
			bound:  kr.KeyRangeBound{uint64(10)},
			key:    kr.KeyRangeBound{uint64(20)},
			types:  []string{qdb.ColumnTypeUinteger},
			expect: true,
		},
		{
			name:   "uint64: bound > key",
			bound:  kr.KeyRangeBound{uint64(30)},
			key:    kr.KeyRangeBound{uint64(20)},
			types:  []string{qdb.ColumnTypeUinteger},
			expect: false,
		},
		{
			name:   "uint64: bound == key",
			bound:  kr.KeyRangeBound{uint64(20)},
			key:    kr.KeyRangeBound{uint64(20)},
			types:  []string{qdb.ColumnTypeUinteger},
			expect: false,
		},
		{
			name:   "uuid hashed: bound < key",
			bound:  kr.KeyRangeBound{uint64(10)},
			key:    kr.KeyRangeBound{uint64(20)},
			types:  []string{qdb.ColumnTypeUUIDHashed},
			expect: true,
		},
		{
			name:   "uuid hashed: bound > key",
			bound:  kr.KeyRangeBound{uint64(30)},
			key:    kr.KeyRangeBound{uint64(20)},
			types:  []string{qdb.ColumnTypeUUIDHashed},
			expect: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := kr.CmpRangesLess(tt.bound, tt.key, tt.types)
			assert.Equal(t, tt.expect, result)
		})
	}
}

func TestCmpRangesEqual_UUIDHashed(t *testing.T) {
	assert.True(t, kr.CmpRangesEqual(
		kr.KeyRangeBound{uint64(20)},
		kr.KeyRangeBound{uint64(20)},
		[]string{qdb.ColumnTypeUUIDHashed},
	))
	assert.False(t, kr.CmpRangesEqual(
		kr.KeyRangeBound{uint64(20)},
		kr.KeyRangeBound{uint64(30)},
		[]string{qdb.ColumnTypeUUIDHashed},
	))
}

func TestKeyRangeBoundFromStrings_UUIDCanonicalizes(t *testing.T) {
	bound, err := kr.KeyRangeBoundFromStrings(
		[]string{qdb.ColumnTypeUUID},
		[]string{"00000000000000000000000000000001"},
	)

	assert.NoError(t, err)
	assert.Equal(t, []any{"00000000-0000-0000-0000-000000000001"}, bound)

	_, err = kr.KeyRangeBoundFromStrings(
		[]string{qdb.ColumnTypeUUID},
		[]string{"x00000000-0000-0000-0000-000000000001y"},
	)
	assert.Error(t, err)
}

func TestKeyRangeBoundFromStrings_UUIDHashed(t *testing.T) {
	bound, err := kr.KeyRangeBoundFromStrings(
		[]string{qdb.ColumnTypeUUIDHashed},
		[]string{"018F4B8E-37F0-7CC4-B5F2-0F62D09CA662"},
	)
	assert.NoError(t, err)
	assert.Equal(t, []any{"018f4b8e-37f0-7cc4-b5f2-0f62d09ca662"}, bound)
}

func TestCmpRangesLess_Integer(t *testing.T) {
	tests := []struct {
		name   string
		bound  kr.KeyRangeBound
		key    kr.KeyRangeBound
		types  []string
		expect bool
	}{
		{
			name:   "int64: bound < key (negative)",
			bound:  kr.KeyRangeBound{int64(-10)},
			key:    kr.KeyRangeBound{int64(10)},
			types:  []string{qdb.ColumnTypeInteger},
			expect: true,
		},
		{
			name:   "int64: bound > key",
			bound:  kr.KeyRangeBound{int64(30)},
			key:    kr.KeyRangeBound{int64(20)},
			types:  []string{qdb.ColumnTypeInteger},
			expect: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := kr.CmpRangesLess(tt.bound, tt.key, tt.types)
			assert.Equal(t, tt.expect, result)
		})
	}
}

func TestCmpRangesLess_String(t *testing.T) {
	tests := []struct {
		name   string
		bound  kr.KeyRangeBound
		key    kr.KeyRangeBound
		types  []string
		expect bool
	}{
		{
			name:   "string: bound < key",
			bound:  kr.KeyRangeBound{"apple"},
			key:    kr.KeyRangeBound{"banana"},
			types:  []string{qdb.ColumnTypeVarchar},
			expect: true,
		},
		{
			name:   "string: bound > key",
			bound:  kr.KeyRangeBound{"zebra"},
			key:    kr.KeyRangeBound{"apple"},
			types:  []string{qdb.ColumnTypeVarchar},
			expect: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := kr.CmpRangesLess(tt.bound, tt.key, tt.types)
			assert.Equal(t, tt.expect, result)
		})
	}
}

func TestCmpRangesLessStringsDeprecated(t *testing.T) {
	tests := []struct {
		name   string
		bound  string
		key    string
		expect bool
	}{
		{
			name:   "same length: lexicographically less",
			bound:  "abc",
			key:    "abd",
			expect: true,
		},
		{
			name:   "same length: lexicographically greater",
			bound:  "abd",
			key:    "abc",
			expect: false,
		},
		{
			name:   "same length: equal",
			bound:  "abc",
			key:    "abc",
			expect: false,
		},
		{
			name:   "shorter bound wins over lexicographic order",
			bound:  "z",
			key:    "aa",
			expect: true,
		},
		{
			name:   "longer bound loses over lexicographic order",
			bound:  "aa",
			key:    "z",
			expect: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := kr.CmpRangesLessStringsDeprecated(tt.bound, tt.key)
			assert.Equal(t, tt.expect, result)
		})
	}
}

func TestCmpRangesLess_DeprecatedString(t *testing.T) {
	tests := []struct {
		name   string
		bound  kr.KeyRangeBound
		key    kr.KeyRangeBound
		types  []string
		expect bool
	}{
		{
			name:   "deprecated string: custom comparison",
			bound:  kr.KeyRangeBound{"a"},
			key:    kr.KeyRangeBound{"b"},
			types:  []string{qdb.ColumnTypeVarcharDeprecated},
			expect: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := kr.CmpRangesLess(tt.bound, tt.key, tt.types)
			assert.Equal(t, tt.expect, result)
		})
	}
}

func TestCmpRangesLess_PanicOnTypeMismatch(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("Expected panic on type mismatch")
		}
	}()

	bound := kr.KeyRangeBound{"not-a-number"}
	key := kr.KeyRangeBound{uint64(10)}
	types := []string{qdb.ColumnTypeUinteger}

	kr.CmpRangesLess(bound, key, types)
}

func TestKeyRangeFromDB(t *testing.T) {
	tests := []struct {
		name     string
		krdb     *qdb.KeyRange
		colTypes []string
		want     *kr.KeyRange
		wantErr  bool
	}{
		{
			name: "integer column and metadata fields",
			krdb: &qdb.KeyRange{
				ShardID:        "sh1",
				KeyRangeID:     "kr1",
				DistributionId: "ds1",
				Locked:         true,
				Version:        3,
				LowerBound:     [][]byte{binary.AppendVarint(nil, -42)},
			},
			colTypes: []string{qdb.ColumnTypeInteger},
			want: &kr.KeyRange{
				ShardID:      "sh1",
				ID:           "kr1",
				Distribution: "ds1",
				IsLocked:     true,
				Version:      3,
				ColumnTypes:  []string{qdb.ColumnTypeInteger},
				LowerBound:   kr.KeyRangeBound{int64(-42)},
			},
		},
		{
			name: "uinteger column",
			krdb: &qdb.KeyRange{
				ShardID:        "sh2",
				KeyRangeID:     "kr2",
				DistributionId: "ds2",
				LowerBound:     [][]byte{binary.AppendUvarint(nil, 100500)},
			},
			colTypes: []string{qdb.ColumnTypeUinteger},
			want: &kr.KeyRange{
				ShardID:      "sh2",
				ID:           "kr2",
				Distribution: "ds2",
				ColumnTypes:  []string{qdb.ColumnTypeUinteger},
				LowerBound:   kr.KeyRangeBound{uint64(100500)},
			},
		},
		{
			name: "hashed columns (varchar hashed and uuid hashed)",
			krdb: &qdb.KeyRange{
				KeyRangeID: "kr3",
				LowerBound: [][]byte{
					binary.AppendUvarint(nil, 777),
					binary.AppendUvarint(nil, 888),
				},
			},
			colTypes: []string{qdb.ColumnTypeVarcharHashed, qdb.ColumnTypeUUIDHashed},
			want: &kr.KeyRange{
				ID:          "kr3",
				ColumnTypes: []string{qdb.ColumnTypeVarcharHashed, qdb.ColumnTypeUUIDHashed},
				LowerBound:  kr.KeyRangeBound{uint64(777), uint64(888)},
			},
		},
		{
			name: "varchar and deprecated varchar columns",
			krdb: &qdb.KeyRange{
				KeyRangeID: "kr4",
				LowerBound: [][]byte{[]byte("alpha"), []byte("beta")},
			},
			colTypes: []string{qdb.ColumnTypeVarchar, qdb.ColumnTypeVarcharDeprecated},
			want: &kr.KeyRange{
				ID:          "kr4",
				ColumnTypes: []string{qdb.ColumnTypeVarchar, qdb.ColumnTypeVarcharDeprecated},
				LowerBound:  kr.KeyRangeBound{"alpha", "beta"},
			},
		},
		{
			name: "uuid column canonicalizes input",
			krdb: &qdb.KeyRange{
				KeyRangeID: "kr5",
				LowerBound: [][]byte{[]byte("018F4B8E-37F0-7CC4-B5F2-0F62D09CA662")},
			},
			colTypes: []string{qdb.ColumnTypeUUID},
			want: &kr.KeyRange{
				ID:          "kr5",
				ColumnTypes: []string{qdb.ColumnTypeUUID},
				LowerBound:  kr.KeyRangeBound{"018f4b8e-37f0-7cc4-b5f2-0f62d09ca662"},
			},
		},
		{
			name: "composite key with integer and varchar",
			krdb: &qdb.KeyRange{
				KeyRangeID: "kr6",
				LowerBound: [][]byte{
					binary.AppendVarint(nil, 10),
					[]byte("shard-key"),
				},
			},
			colTypes: []string{qdb.ColumnTypeInteger, qdb.ColumnTypeVarchar},
			want: &kr.KeyRange{
				ID:          "kr6",
				ColumnTypes: []string{qdb.ColumnTypeInteger, qdb.ColumnTypeVarchar},
				LowerBound:  kr.KeyRangeBound{int64(10), "shard-key"},
			},
		},
		{
			name: "empty column types",
			krdb: &qdb.KeyRange{
				KeyRangeID: "kr7",
				LowerBound: [][]byte{},
			},
			colTypes: []string{},
			want: &kr.KeyRange{
				ID:          "kr7",
				ColumnTypes: []string{},
				LowerBound:  kr.KeyRangeBound{},
			},
		},
		{
			name: "invalid uuid returns error",
			krdb: &qdb.KeyRange{
				KeyRangeID: "kr-invalid",
				LowerBound: [][]byte{[]byte("not-a-valid-uuid")},
			},
			colTypes: []string{qdb.ColumnTypeUUID},
			want:     nil,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := kr.KeyRangeFromDB(tt.krdb, tt.colTypes)
			if tt.wantErr {
				assert.Error(t, err)
				assert.Nil(t, got)
				return
			}

			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
