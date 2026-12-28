package tsa

import (
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/txstatus"
)

const DefaultTSATimeout = 500 * time.Millisecond

type NetChecker struct {
}

// CheckTSA checks the TSA for a given shard and returns the result, comment, and error.
// CheckTSA do not use the cache, it always check the TSA.
// The check will timeout after DefaultTSATimeout (500ms) and consider the host dead.
//
// Parameters:
//   - sh: The shard to check the TSA for.
//
// Returns:
//   - CheckResult: A struct containing the result of the TSA check.
//   - error: An error if any occurred during the process.
func (NetChecker) CheckTSA(sh shard.ShardHostInstance, timeout time.Duration) (CheckResult, error) {

	if err := sh.Send(&pgproto3.Query{
		String: "SHOW transaction_read_only",
	}); err != nil {
		spqrlog.Zero.Debug().
			Uint("shard", sh.ID()).
			Err(err).
			Msg("netchecker: failed to send transaction_read_only")
		return CheckResult{
			Alive:  false,
			RW:     false,
			Reason: "failed to send transaction_read_only",
		}, err
	}

	readWrite := false
	reason := "empty"
	var checkErr error

	if timeout != 0 {
		// Reset deadline so connection will be re-usable after storing in the pool/
		defer func() { _ = sh.Instance().Conn().SetReadDeadline(time.Time{}) }()
	}

	for {
		if timeout != 0 {
			if err := sh.Instance().Conn().SetReadDeadline(time.Now().Add(DefaultTSATimeout)); err != nil {
				return CheckResult{}, err
			}
		}

		msg, err := sh.Receive()

		if err != nil {
			spqrlog.Zero.Debug().
				Uint("shard", sh.ID()).
				Err(err).
				Msg("netchecker: received an error while receiving the next message")
			return CheckResult{
				Alive:  false,
				RW:     false,
				Reason: "received an error while receiving the next message",
			}, err
		}

		spqrlog.Zero.Debug().
			Uint("shard", sh.ID()).
			Str("type", fmt.Sprintf("%T", msg)).
			Interface("message", msg).
			Msg("netchecker: shard has received the next message")

		switch qt := msg.(type) {
		case *pgproto3.DataRow:
			if len(qt.Values) == 1 && len(qt.Values[0]) == 3 && qt.Values[0][0] == 'o' && qt.Values[0][1] == 'f' && qt.Values[0][2] == 'f' {
				readWrite = true
				reason = "primary"
			} else if len(qt.Values) == 1 && len(qt.Values[0]) == 2 && qt.Values[0][0] == 'o' && qt.Values[0][1] == 'n' {
				readWrite = false
				reason = "replica"
			} else {
				spqrlog.Zero.Debug().
					Uint("shard", sh.ID()).
					Msg("netchecker: unexpected datarow while calculating")
				return CheckResult{
					Alive:  false,
					RW:     false,
					Reason: fmt.Sprintf("unexpected datarow received: %v", qt.Values),
				}, fmt.Errorf("unexpected datarow received: %v", qt.Values)
			}

		case *pgproto3.ErrorResponse:
			/* The background checker can return this connection to the pool after ReadyForQuery. */
			checkErr = spqrerror.New(qt.Code, qt.Message)

		case *pgproto3.ReadyForQuery:
			if checkErr != nil {
				return CheckResult{Reason: checkErr.Error()}, checkErr
			}
			if txstatus.TXStatus(qt.TxStatus) != txstatus.TXIDLE {
				spqrlog.Zero.Debug().
					Uint("shard", sh.ID()).
					Msg("netchecker: got unsync connection while calculating")
				return CheckResult{
					Alive:  false,
					RW:     readWrite,
					Reason: "the connection was unsynced while acquiring it",
				}, fmt.Errorf("the connection was unsynced while acquiring it")
			}

			spqrlog.Zero.Debug().
				Uint("shard", sh.ID()).
				Bool("read-write", readWrite).
				Bool("alive", true).
				Msg("netchecker: finished")
			return CheckResult{
				Alive:  true,
				RW:     readWrite,
				Reason: reason,
			}, nil
		}
	}
}
