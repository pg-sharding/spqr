package qdb

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestPackToEtcdCommands(t *testing.T) {
	t.Run("test happy path pack commands", func(t *testing.T) {
		is := assert.New(t)
		statements := []QdbStatement{
			{Cmd: QdbCmd{Type: CmdPut, Key: "test1", Value: "val1"}},
			{Cmd: QdbCmd{Type: CmdDelete, Key: "test3"}},
		}
		expectedOps := []clientv3.Op{
			clientv3.OpPut("test1", "val1"),
			clientv3.OpDelete("test3"),
		}
		expectedConditions := []clientv3.Cmp{}
		actualOps, conditions, err := packEtcdCommands(statements)
		is.NoError(err)
		is.Equal(expectedOps, actualOps)
		is.Equal(expectedConditions, conditions)
	})
	t.Run("test unknown type", func(t *testing.T) {
		is := assert.New(t)
		statements := []QdbStatement{
			{Cmd: QdbCmd{Type: 7, Key: "test1", Value: "val1"}},
			{Cmd: QdbCmd{Type: CmdDelete, Key: "test3"}},
		}
		_, _, err := packEtcdCommands(statements)
		is.EqualError(err, "malformed operation type: 7")

	})
}

func TestExactMatchedKVs(t *testing.T) {
	t.Run("filters out prefixed keys", func(t *testing.T) {
		is := assert.New(t)
		resp := &clientv3.GetResponse{
			Kvs: []*mvccpb.KeyValue{
				{Key: []byte("/reference_relations/zz"), Value: []byte("zz")},
				{Key: []byte("/reference_relations/zzx"), Value: []byte("zzx")},
			},
		}

		matched := exactMatchedKVs(resp, "/reference_relations/zz")
		is.Len(matched, 1)
		is.Equal([]byte("/reference_relations/zz"), matched[0].Key)
	})

	t.Run("returns empty for missing exact key", func(t *testing.T) {
		is := assert.New(t)
		resp := &clientv3.GetResponse{
			Kvs: []*mvccpb.KeyValue{
				{Key: []byte("/reference_relations/zzx"), Value: []byte("zzx")},
			},
		}

		matched := exactMatchedKVs(resp, "/reference_relations/zz")
		is.Empty(matched)
	})
}
