package tasks

import (
	"context"

	"github.com/pg-sharding/spqr/pkg/icp"
)

type TaskMgr interface {
	//meta:passthrough
	ListMoveTaskGroups(ctx context.Context) (map[string]*MoveTaskGroup, error)
	//meta:passthrough
	GetMoveTaskGroup(ctx context.Context, id string) (*MoveTaskGroup, error)
	WriteMoveTaskGroup(ctx context.Context, taskGroup *MoveTaskGroup) error
	DropMoveTaskGroup(ctx context.Context, id string, cascade bool) error
	RetryMoveTaskGroup(ctx context.Context, id string, nowait bool, icpCH icp.ICPContextHolder) error
	StopMoveTaskGroup(ctx context.Context, id string, immediate bool) error
	//meta:passthrough
	GetMoveTaskGroupBoundsCache(ctx context.Context, id string) ([][][]byte, int, error)

	//meta:passthrough
	GetTaskGroupStatus(ctx context.Context, id string) (*MoveTaskGroupStatus, error)
	//meta:passthrough
	GetAllTaskGroupStatuses(ctx context.Context) (map[string]*MoveTaskGroupStatus, error)

	//meta:passthrough
	ListMoveTasks(ctx context.Context) (map[string]*MoveTask, error)
	//meta:passthrough
	GetMoveTask(ctx context.Context, id string) (*MoveTask, error)
	DropMoveTask(ctx context.Context, id string, isCascade bool) error

	//meta:passthrough
	ListRedistributeTasks(ctx context.Context) ([]*RedistributeTask, error)
	DropRedistributeTask(ctx context.Context, id string, cascade bool) error

	//meta:passthrough
	GetBalancerTask(ctx context.Context) (*BalancerTask, error)
	WriteBalancerTask(ctx context.Context, task *BalancerTask) error
	DropBalancerTask(ctx context.Context) error
}
