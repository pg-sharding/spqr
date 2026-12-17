package twophasetxmeta

import "context"

type TwoPhaseTxMetaMgr interface {
	SetTwoPhaseTxMetaStorage(context.Context, []string) error
	//meta:read
	GetTwoPhaseTxMetaStorage(context.Context) ([]string, error)
}
