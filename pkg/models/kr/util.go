package kr

import (
	"encoding/binary"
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
		valBytes := EncodeBoundValue(colType, bound[0])
		val, n := binary.Uvarint(valBytes)
		if n <= 0 {
			return nil, fmt.Errorf("cannot decode lower bound %v", valBytes)
		}
		return new(big.Int).SetUint64(val), nil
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
		valInt := value.Int64()
		buf := make([]byte, binary.MaxVarintLen64)
		_ = binary.PutVarint(buf, valInt)
		return KeyRangeBound{buf}, nil
	default:
		return nil, fmt.Errorf("column type \"%s\" is unsupported in conversions", colType)
	}
}
