package kr_test

import (
	"fmt"
	"math/big"
	"testing"

	"github.com/google/uuid"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/stretchr/testify/assert"
)

func TestKeyRangeBoundValue(t *testing.T) {
	assert := assert.New(t)

	uid, err := uuid.Parse("ffffffff-ffff-ffff-ffff-ffffffffffff")
	assert.NoError(err)
	val, err := kr.KeyRangeBoundValue(qdb.ColumnTypeUUID, kr.KeyRangeBound{uid.String()})
	assert.NoError(err)
	expected := big.NewInt(0).Exp(big.NewInt(2), big.NewInt(128), big.NewInt(0))
	expected.Sub(expected, big.NewInt(1))
	assert.Equal(0, expected.Cmp(val))

	uid, err = uuid.Parse("80000000-0000-0000-0000-000000000000")
	assert.NoError(err)
	val, err = kr.KeyRangeBoundValue(qdb.ColumnTypeUUID, kr.KeyRangeBound{uid.String()})
	assert.NoError(err)
	expected = big.NewInt(0).Exp(big.NewInt(2), big.NewInt(127), big.NewInt(0))
	assert.Equal(0, expected.Cmp(val))
}

func TestKeyRangeBoundFromValue(t *testing.T) {
	assert := assert.New(t)

	check := func(val *big.Int, exp string, expErr error) {
		bound, err := kr.KeyRangeBoundFromValue(qdb.ColumnTypeUUID, val)
		if expErr != nil {
			assert.EqualError(err, expErr.Error())
			return
		}
		assert.NoError(err)
		assert.Len(bound, 1)
		uid, ok := bound[0].(string)
		assert.True(ok, "invalid uid type %T", bound[0])
		assert.Equal(exp, uid)
	}

	check(big.NewInt(0).Sub(big.NewInt(0).Exp(big.NewInt(2), big.NewInt(128), big.NewInt(0)), big.NewInt(1)), "ffffffff-ffff-ffff-ffff-ffffffffffff", nil)
	check(big.NewInt(0).Exp(big.NewInt(2), big.NewInt(127), big.NewInt(0)), "80000000-0000-0000-0000-000000000000", nil)
	check(big.NewInt(1), "00000000-0000-0000-0000-000000000001", nil)
	check(big.NewInt(0).Exp(big.NewInt(2), big.NewInt(128), big.NewInt(0)), "", fmt.Errorf("malformed uuid: value length 17 bytes"))
	
}
