package tasks

import (
	"context"

	"github.com/pg-sharding/spqr/pkg/icp"
)

type TaskMgr interface {
	//meta:read
	ListMoveTaskGroups(ctx context.Context) (map[string]*MoveTaskGroup, error)
	//meta:read
	GetMoveTaskGroup(ctx context.Context, id string) (*MoveTaskGroup, error)
	WriteMoveTaskGroup(ctx context.Context, taskGroup *MoveTaskGroup) error
	DropMoveTaskGroup(ctx context.Context, id string, cascade bool) error
	RetryMoveTaskGroup(ctx context.Context, id string, nowait bool, icpCH icp.ICPContextHolder) error
	StopMoveTaskGroup(ctx context.Context, id string, immediate bool) error
	//meta:read
	GetMoveTaskGroupBoundsCache(ctx context.Context, id string) ([][][]byte, int, error)

	//meta:read
	GetTaskGroupStatus(ctx context.Context, id string) (*MoveTaskGroupStatus, error)
	//meta:read
	GetAllTaskGroupStatuses(ctx context.Context) (map[string]*MoveTaskGroupStatus, error)

	//meta:read
	ListMoveTasks(ctx context.Context) (map[string]*MoveTask, error)
	//meta:read
	GetMoveTask(ctx context.Context, id string) (*MoveTask, error)
	DropMoveTask(ctx context.Context, id string, isCascade bool) error

	//meta:read
	ListRedistributeTasks(ctx context.Context) ([]*RedistributeTask, error)
	DropRedistributeTask(ctx context.Context, id string, cascade bool) error

	//meta:read
	GetBalancerTask(ctx context.Context) (*BalancerTask, error)
	WriteBalancerTask(ctx context.Context, task *BalancerTask) error
	DropBalancerTask(ctx context.Context) error
}
