package decode

import (
	"fmt"
	"strings"

	"github.com/pg-sharding/spqr/pkg/models/kr"
	protos "github.com/pg-sharding/spqr/pkg/protos"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/rfqn"
)

// KeyRange returns query to create given key range
// KeyRange returns a string representing a SQL query to create a key range.
//
// Parameters:
// - krg (*protos.KeyRangeInfo): a pointer to a KeyRangeInfo struct containing the information about the key range.
//
// Returns:
// - string: the SQL query to create the key range.
func KeyRange(krg *kr.KeyRange) string {
	/* TODO: composite key support */
	return fmt.Sprintf("CREATE KEY RANGE %s FROM %s ROUTE TO %s FOR DISTRIBUTION %s;", krg.ID, strings.Join(krg.SendRaw(), ","), krg.ShardID, krg.Distribution)
}

// Distribution returns query to create given distribution
// Distribution creates a SQL query to create a distribution based on the provided Distribution struct.
//
// Parameters:
// - ds (*protos.Distribution): a pointer to a Distribution struct containing the distribution information.
// Return type:
// - string: the SQL query for creating the distribution.
func Distribution(ds *protos.Distribution) (string, error) {
	colTypeDefs := make([]string, len(ds.ColumnTypes))
	for i, colType := range ds.ColumnTypes {
		colTypeDef, err := qdb.ColumnTypeDeclaration(colType)
		if err != nil {
			return "", err
		}
		colTypeDefs[i] = colTypeDef
	}
	return fmt.Sprintf("CREATE DISTRIBUTION %s COLUMN TYPES %s;", ds.Id, strings.Join(colTypeDefs, ", ")), nil
}

// DistributedRelation return query to attach relation to distribution
// DistributedRelation returns a SQL query to attach a distributed relation to a distribution.
//
// Parameters:
// - rel (*protos.DistributedRelation): a pointer to a DistributedRelation struct containing the information about the distributed relation.
// - ds (string): the name of the distribution to attach the relation to.
//
// Returns:
// - string: the SQL query to attach the relation to the distribution.
func DistributedRelation(rel *protos.DistributedRelation, ds string) string {
	elems := make([]string, len(rel.DistributionKey))
	for j, el := range rel.DistributionKey {
		if el.HashFunction != "" {
			elems[j] = fmt.Sprintf("%s HASH FUNCTION %s", el.Column, el.HashFunction)
		} else {
			elems[j] = el.Column
		}

	}
	return fmt.Sprintf("ALTER DISTRIBUTION %s ATTACH RELATION %s DISTRIBUTION KEY %s;", ds, rel.Name, strings.Join(elems, ", "))
}

func ReferenceRelation(rel *protos.ReferenceRelation) string {
	autoIncEntry := ""
	if len(rel.SequenceColumns) > 0 {
		cols := make([]string, 0, len(rel.SequenceColumns))
		for col := range rel.SequenceColumns {
			cols = append(cols, fmt.Sprintf("\"%s\"", col))
		}
		autoIncEntry = fmt.Sprintf("AUTO INCREMENT %s", strings.Join(cols, ", "))
	}
	return fmt.Sprintf("CREATE REFERENCE RELATION %s %s ON SHARDS %s;", rfqn.RelationFQNFromProto(rel.RelName).QuotedString(), autoIncEntry, strings.Join(rel.ShardIds, ", "))
}
