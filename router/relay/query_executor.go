package relay

import (
	"context"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/client"
	"github.com/pg-sharding/spqr/router/pgcopy"
	"github.com/pg-sharding/spqr/router/poolmgr"
)

type QueryDesc struct {
	Msg           pgproto3.FrontendMessage
	preparedQuery string

	simple    bool
	ParamsNum int
	exec      *pgproto3.Execute
}

type ExecutorState struct {
	doFinalizeTx       bool
	attachedCopy       bool
	copyAggregateCount bool
	expectRowDesc      bool

	savedBegin    *pgproto3.Query
	cc            *pgproto3.CommandComplete
	eMsg          *pgproto3.ErrorResponse
	completionMsg pgproto3.BackendMessage

	replyEmptyQuery bool
	portalSuspended bool
	implicitTx      bool

	/* misc for Copy */
	copyStmt lyx.Node

	/* XXX: make gang table here */
	activeShards []kr.ShardKey
}

// Execute required command via
// some protoc-specific logic
type QueryStateExecutor interface {
	txstatus.TxStatusMgr

	poolmgr.GangMgr

	Client() client.RouterClient

	StartBlock()
	FinishBlock()
	ResetBlock()

	/* Do all gang allocation required for plan processing */
	InitPlan(p plan.Plan) error

	/* Try route to already acquired routes */
	TryMatchExecTargets(p plan.Plan, ds []kr.ShardKey) (plan.Plan, error)

	DeploySliceTransactionBlock() error
	DeploySliceTransactionQuery(query string) error

	ExecBegin(query string, st *lyx.TransactionStmt, implicit bool) error
	ExecCommit(query string) error
	ExecRollback(query string) error

	SetCommandCompleteTag(commandTag string)

	/* Copy execution */
	ProcCopyPrepare(ctx context.Context, stmt *lyx.Copy, attached bool) (*pgcopy.CopyState, error)
	ProcCopy(ctx context.Context, data *pgproto3.CopyData, cps *pgcopy.CopyState) ([]byte, error)
	ProcCopyComplete(query pgproto3.FrontendMessage, s bool) (txstatus.TXStatus, error)

	ExecuteSlice(qd *QueryDesc, topPlan plan.Plan, replyCl bool) error

	DeriveCommandComplete() error
	SendCommandComplete() error
	CompleteTx(mgr poolmgr.GangMgr) error
	RFQ() *pgproto3.ReadyForQuery

	ImplicitTx() bool

	ReplyEmptyQuery()
	FailStatement(err *pgproto3.ErrorResponse)
	StatementFailed() bool

	ExecSet(rst RelayStateMgr, query, name, value string, isLocal bool) error
	ExecReset(rst RelayStateMgr, query, name string) error
	ExecResetMetadata(rst RelayStateMgr, query, setting string) error

	ExpandRoutes(routes []kr.ShardKey) error

	Reset()

	/* Release session cache */
	Close()
}
