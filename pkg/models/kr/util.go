package kr

import (
	"fmt"
	"math/big"

	"github.com/google/uuid"
	"github.com/pg-sharding/spqr/qdb"
)

func KeyRangeBoundValue(colType string, bound KeyRangeBound) (*big.Int, error) {
	if len(bound) != 1 {
		return nil, fmt.Errorf("only one-dimensional bounds are supported in conversions")
	}
	switch colType {
	case qdb.ColumnTypeUUID:
		valBytes := string(EncodeBoundValue(colType, bound[0]))
		valUUID, err := uuid.Parse(valBytes)
		if err != nil {
			return nil, err
		}
		return new(big.Int).SetBytes(valUUID[:]), nil
	case qdb.ColumnTypeUUIDHashed, qdb.ColumnTypeVarcharHashed:
		valUint, ok := bound[0].(uint64)
		if !ok {
			return nil, fmt.Errorf("malformed key range bound: value is %T type, not uint64", bound[0])
		}
		return big.NewInt(0).SetUint64(valUint), nil
	default:
		return nil, fmt.Errorf("column type \"%s\" is unsupported in conversions", colType)
	}
}

func KeyRangeBoundFromValue(colType string, value *big.Int) (KeyRangeBound, error) {
	switch colType {
	case qdb.ColumnTypeUUID:
		buf := make([]byte, 16)
		if len(value.Bytes()) > 16 {
			return nil, fmt.Errorf("malformed uuid: value length %d bytes", len(value.Bytes()))
		}
		valUUID, err := uuid.FromBytes(value.FillBytes(buf))
		if err != nil {
			return nil, err
		}
		return KeyRangeBound{valUUID.String()}, nil
	case qdb.ColumnTypeUUIDHashed, qdb.ColumnTypeVarcharHashed:
		return KeyRangeBound{value.Uint64()}, nil
	default:
		return nil, fmt.Errorf("column type \"%s\" is unsupported in conversions", colType)
	}
}
