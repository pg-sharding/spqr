package twopc

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/config"
	"github.com/pg-sharding/spqr/pkg/icp"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/qdb"
	"github.com/pg-sharding/spqr/router/server"

	"github.com/pg-sharding/spqr/pkg/client"
	"github.com/pg-sharding/spqr/pkg/session"
)

const (
	CommitStrategyBestEffort = config.CommitStrategyBestEffort
	CommitStrategy1pc        = config.CommitStrategy1pc
	CommitStrategy2pc        = config.CommitStrategy2pc
)

/* This function accept nil as DCStateKeeper for some configurations */
func ExecuteTwoPhaseCommit(q qdb.DCStateKeeper,
	cl client.Client,
	s server.Server) (txstatus.TXStatus, error) {
	ctx, cancel := context.WithCancel(spqrlog.WithClient(context.Background(), cl))
	defer cancel()

	/*
	* go along first phase
	 */
	guc, err := cl.FindBoolGUC(session.SPQR_REPLY_NOTICE)
	if err != nil {
		return txstatus.TXERR, err
	}

	eagerCleanupGuc, err := cl.FindBoolGUC(session.SPQR_EAGER_CLEANUP_2PC)
	if err != nil {
		return txstatus.TXERR, err
	}

	gid := cl.NextGID()
	if gid == "" {
		uid7, err := uuid.NewV7()
		if err != nil {
			return txstatus.TXERR, err
		}
		gid = uid7.String()
	}

	/* XXX: we actually accept nil as valid DCStateKeeper, so be carefull */
	if q != nil {
		if ok, err := q.AcquireTxOwnership(ctx, gid, true, true); err != nil {
			return txstatus.TXERR, err
		} else if !ok {
			return txstatus.TXERR, spqrerror.Newf(spqrerror.SPQR_TWO_PHASE_ERROR, "failed to acquire ownership for tx \"%s\"", gid)
		}

		/* We are holding lock on this GID while alive. */
		defer func() { _ = q.ReleaseTxOwnership(ctx, gid) }()
	}

	if config.RouterConfig().EnableICP {
		if err := icp.CheckControlPoint(cl, icp.TwoPhaseBeforePrepareCP); err != nil {
			return txstatus.TXERR, err
		}
	}

	/* Store our intentions in state keeper */
	shs := []string{}

	for _, dsh := range s.Datashards() {
		shs = append(shs, dsh.SHKey().Name)
	}

	/* XXX: we actually accept nil as valid DCStateKeeper, so be carefull */
	if q != nil {
		if err := q.RecordTwoPhaseMembers(ctx, gid, shs); err != nil {
			return txstatus.TXERR, err
		}

		/* From this point, 2PC GID is visible for other actors,
		* including external clients running qdb inspect queries and
		* recovery goroutines.
		 */
	}

	if config.RouterConfig().EnableICP {
		if err := icp.CheckControlPoint(cl, icp.TwoPhaseAfterRecordMembersCP); err != nil {
			return txstatus.TXERR, err
		}
	}

	retST := txstatus.TXERR

	undoShards := []shard.ShardHostInstance{}

	defer func() {
		/* If any error, try to happy-path error recovery with simple undo */

		anyErr := false

		for _, dsh := range undoShards {
			_, err := shard.DeployTxOnShard(dsh, &pgproto3.Query{
				String: fmt.Sprintf(`ROLLBACK PREPARED '%s'`, gid),
			}, "rollback prepared", txstatus.TXIDLE)

			if guc.Get(cl) {
				_ = cl.ReplyNotice(
					fmt.Sprintf("rollback prepared %s on %s",
						gid, dsh.InstanceHostname()))
			}

			/* Try next shard */
			if err != nil {
				anyErr = true
				spqrlog.ForClient(cl).Error().Err(err).Str("shard", dsh.InstanceHostname()).Msg("happy path error recovery failed on shard")
			}
		}

		/* XXX: consider opt-in for doing this unconditionally */
		if eagerCleanupGuc.Get(cl) && undoShards != nil {
			/* If we managed to rollback tx on all shards, also cleanup two phase metadata */
			if !anyErr {
				if _, err := q.RemoveTXData(ctx, gid); err != nil {
					spqrlog.ForClient(cl).Error().Err(err).Msg("happy path error recovery failed to cleanup two phase metadata")
				}
			}
		}
	}()

	for _, dsh := range s.Datashards() {
		/* st is guaranteed TXIDLE when err == nil; DeployTxOnShard validates expTx */
		_, err := shard.DeployTxOnShard(dsh, &pgproto3.Query{
			String: fmt.Sprintf(`PREPARE TRANSACTION '%s'`, gid),
		}, "prepare tx", txstatus.TXIDLE)

		/* err may be a purely network error  */
		undoShards = append(undoShards, dsh)

		if err != nil {
			/* TODO: assert st == txstatus.TXERR? */
			return txstatus.TXERR, err
		}

		if guc.Get(cl) {
			_ = cl.ReplyNotice(fmt.Sprintf("prepare tx %s on %s", gid, dsh.InstanceHostname()))
		}
	}

	if config.RouterConfig().EnableICP {
		if err := icp.CheckControlPoint(cl, icp.TwoPhaseDecisionCP); err != nil {
			spqrlog.ForClient(cl).Info().
				Uint("client", cl.ID()).
				Str("txid", gid).
				Err(err).
				Msg("error while checking control point")
		}
	}

	/* past this line, there is no way back. We actually can reset undoShards
	* after tx state in dcs, but this will require additional tx status re-check, so
	* don't bother with that */
	undoShards = nil

	/* XXX: we actually accept nil as valid DCStateKeeper, so be carefull */
	if q != nil {
		if err := q.ChangeTxStatus(ctx, gid, qdb.TwoPhaseP1, qdb.TwoPhaseInitState); err != nil {
			return txstatus.TXERR, err
		}
	}

	spqrlog.ForClient(cl).Info().Uint("client", cl.ID()).Str("txid", gid).Msg("first phase succeeded")

	if config.RouterConfig().EnableICP {
		if err := icp.CheckControlPoint(cl, icp.TwoPhaseDecisionCP2); err != nil {
			spqrlog.ForClient(cl).Info().Uint("client", cl.ID()).Str("txid", gid).Err(err).Msg("error while checking control point")
			return txstatus.TXERR, err
		}
	}

	for _, dsh := range s.Datashards() {
		st, err := shard.DeployTxOnShard(dsh, &pgproto3.Query{
			String: fmt.Sprintf(`COMMIT PREPARED '%s'`, gid),
		}, "commit prepared", txstatus.TXIDLE)

		if err != nil {
			/* TODO: assert st == txstatus.TXERR? */
			/* XXX: We now should discard all connection
			* and let recovery algorithm complete tx */
			return txstatus.TXERR, err
		}

		if st != txstatus.TXIDLE {
			/* assert st == txtstatus.TXERR? */
			/* XXX: We now should discard all connection
			* and let recovery algorithm complete tx */
			return txstatus.TXERR, spqrerror.New(spqrerror.SPQR_TWO_PHASE_ERROR, "unexpected 2pc member response")
		}

		if guc.Get(cl) {
			_ = cl.ReplyNotice(fmt.Sprintf("commit prepared tx %s on %s", gid, dsh.InstanceHostname()))
		}

		spqrlog.ForClient(cl).Info().Uint("client", cl.ID()).Str("status", st.String()).Str("shard", dsh.ShardKeyName()).Str("txid", gid).Msg("committed on shard")

		retST = st
	}

	if config.RouterConfig().EnableICP {
		if err := icp.CheckControlPoint(cl, icp.TwoPhaseAfterCommitCP); err != nil {
			spqrlog.ForClient(cl).Info().Uint("client", cl.ID()).Str("txid", gid).Err(err).Msg("error while checking control point")
		}
	}

	/* XXX: we actually accept nil as valid DCStateKeeper, so be carefull */
	if q != nil {
		if err := q.ChangeTxStatus(ctx, gid, qdb.TwoPhaseP2, qdb.TwoPhaseP1); err != nil {
			return txstatus.TXERR, err
		}

		/* XXX: consider opt-in for doing this unconditionally */
		if eagerCleanupGuc.Get(cl) {
			if _, err := q.RemoveTXData(ctx, gid); err != nil {
				spqrlog.ForClient(cl).Error().Err(err).Msg("happy path error recovery failed to cleanup two phase metadata")
			}
		}
	}

	return retST, nil
}
