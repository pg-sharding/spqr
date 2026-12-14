package twophasetxmeta

import "context"

type TwoPhaseTxMetaMgr interface {
	SetTwoPhaseTxMetaStorage(context.Context, []string) error
	//meta:passthrough
	GetTwoPhaseTxMetaStorage(context.Context) ([]string, error)
}
