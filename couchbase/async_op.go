package couchbase

import (
	"context"

	"github.com/couchbase/gocbcore/v10"
)

type AsyncOp interface {
	Resolve()
	Wait(op gocbcore.PendingOp, err error) error
}

type asyncOp struct {
	ctx    context.Context
	signal chan struct{}
}

func (m *asyncOp) Resolve() {
	select {
	case m.signal <- struct{}{}:
	default:
	}
}

func (m *asyncOp) Wait(op gocbcore.PendingOp, err error) error {
	if err != nil {
		return err
	}

	select {
	case <-m.ctx.Done():
		if op != nil {
			op.Cancel()
		}
		return m.ctx.Err()
	case <-m.signal:
		return nil
	}
}

func NewAsyncOp(ctx context.Context) AsyncOp {
	return &asyncOp{
		signal: make(chan struct{}, 1),
		ctx:    ctx,
	}
}
