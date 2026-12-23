package relay

import (
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/session"
	"github.com/pg-sharding/spqr/pkg/txstatus"
	"github.com/pg-sharding/spqr/router/client"
	"github.com/pg-sharding/spqr/router/rerrors"
)

func virtualParamTransformName(name string) string {
	retName := name
	if after, ok := strings.CutPrefix(retName, "__spqr__."); ok {
		retName = "__spqr__" + after
	}

	return retName
}

func DispatchSlice(qd *QueryDesc,
	p plan.Plan, cl client.RouterClient, replyCl bool) error {

	if p == nil {
		return spqrerror.New(spqrerror.SPQR_UNEXPECTED, "cannot dispatch query slice without a plan")
	}

	serv := cl.Server()

	et := p.ExecutionTargets()
	if len(et) == 0 {
		for _, ds := range serv.Datashards() {
			et = append(et, ds.SHKey())
		}
	}

	guc, err := cl.FindBoolGUC(session.SPQR_LINEARIZE_DISPATCH)
	if err != nil {
		return err
	}

	// All contenders lock the same first shard in DataShardsRoutes order.
	// In autocommit that lock would be released before the remaining sends.
	forced := guc.Get(cl)
	opts := p.Opts()
	parallelTail := opts.ParallelXactLock && !forced && len(et) > 1 &&
		(qd.simple || qd.exec.MaxRows == 0) && serv.TxStatus() == txstatus.TXACT

	for i, targ := range et {
		forceLinearize := forced || opts.AutoLinearize && (!parallelTail || i == 0)

		if qd.simple {

			/*
			* This is only execution path for non-top level slice
			 */
			if ovMsg := p.GetGangMemberMsg(targ); ovMsg != "" {
				/* Uh, oh, this is very ugly hack */

				if err := serv.SendShard(&pgproto3.Query{
					String: ovMsg,
				}, targ); err != nil {
					return err
				}
			} else {
				/* Assert for IsQuery here? */
				if err := serv.SendShard(qd.Msg, targ); err != nil {
					return err
				}
			}

			if forceLinearize {
				guc, err := cl.FindBoolGUC(session.SPQR_REPLY_NOTICE)
				if err != nil {
					return err
				}
				if guc.Get(cl) {
					_ = cl.ReplyNotice(fmt.Sprintf("dispatch prefetching results from shard %s", targ.Name))
				}

				if err := serv.PrefetchResult(targ, 1); err != nil {
					return err
				}
			}
		} else {
			/* this message is actually bind */
			if err := serv.SendShard(qd.Msg, targ); err != nil {
				return err
			}

			if err := serv.SendShard(qd.exec, targ); err != nil {
				return err
			}

			if qd.exec.MaxRows == 0 {
				if err := serv.SendShard(pgsync, targ); err != nil {
					return err
				}

				if forceLinearize {
					guc, err := cl.FindBoolGUC(session.SPQR_REPLY_NOTICE)
					if err != nil {
						return err
					}
					if guc.Get(cl) {
						_ = cl.ReplyNotice(fmt.Sprintf("dispatch prefetching results from shard %s", targ.Name))
					}

					if err := serv.PrefetchResult(targ, 1); err != nil {
						return err
					}
				}

			} else {
				msg, err := cl.Peek()
				if err != nil {
					return err
				}
				switch msg.(type) {
				case *pgproto3.Sync:

					if err := serv.SendShard(pgsync, targ); err != nil {
						return err
					}

					if forceLinearize {
						guc, err := cl.FindBoolGUC(session.SPQR_REPLY_NOTICE)
						if err != nil {
							return err
						}
						if guc.Get(cl) {
							_ = cl.ReplyNotice(fmt.Sprintf("dispatch prefetching results from shard %s", targ.Name))
						}

						if err := serv.PrefetchResult(targ, 1); err != nil {
							return err
						}
					}

				case *pgproto3.Flush:
					/* empty buffer */
					_, _ = cl.Receive()
					/* XXX: this is ugly & insane... anyway, work for simple cases... */
					if err := serv.SendShard(pgflush, targ); err != nil {
						return err
					}
				case *pgproto3.Close, *pgproto3.Parse, *pgproto3.Bind, *pgproto3.Describe:
					/* Thats ok, ignore */
					if err := serv.SendShard(pgflush, targ); err != nil {
						return err
					}

					if err := serv.PrefetchUntilCommandComplete(targ); err != nil {
						return err
					}
				default:
					return rerrors.NewExecutorSyncLostError().Detail(fmt.Sprintf("non sync of flush query for dispatch: %T", msg))
				}
			}
		}
	}

	if parallelTail {
		// Check every reply before forwarding rows so a lock timeout leaves the client in TXERR.
		var firstErr error
		for _, targ := range et[1:] {
			if err := serv.PrefetchResult(targ, 1); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if firstErr != nil {
			return firstErr
		}
	}

	rGuc, err := cl.FindBoolGUC(session.SPQR_REPLY_NOTICE)
	if err != nil {
		return err
	}
	if rGuc.Get(cl) && replyCl {
		_ = replyShardMatchesWithHosts(cl, serv, et)
	}
	return nil
}
