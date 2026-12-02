package couchbase

import (
	"context"
	"errors"
	"time"

	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

const defaultDocOpTimeout = 30 * time.Second

var (
	errNilAgent      = errors.New("couchbase agent is nil")
	createDocumentFn = CreateDocument
	createXattrsFn   = CreateXattrs
	updateDocumentFn = UpdateDocument
	deleteDocumentFn = DeleteDocument
	upsertXattrsFn   = UpsertXattrs
	getXattrsFn      = GetXattrs
	getDocumentFn    = Get
	createPathFn     = CreatePath
	deletePathFn     = DeletePath
)

func resolveDocOpDeadline(ctx context.Context) time.Time {
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			return deadline
		}
	}
	return time.Now().Add(defaultDocOpTimeout)
}

func extractMutateInErr(result *gocbcore.MutateInResult, err error) error {
	if err != nil {
		return err
	}
	if result != nil {
		for _, op := range result.Ops {
			if op.Err != nil {
				return op.Err
			}
		}
	}
	return nil
}

// CreateXattrs atomically creates a new empty-body document with the given XATTR
// using SubdocDocFlagAddDoc so concurrent writers can never wipe existing XATTRs.
func CreateXattrs(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path string,
	value []byte,
	expiry uint32,
) error {
	if agent == nil {
		return errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan error, 1)

	op, err := agent.MutateIn(gocbcore.MutateInOptions{
		Key:   id,
		Flags: memd.SubdocDocFlagAddDoc,
		Ops: []gocbcore.SubDocOp{
			{
				Op:    memd.SubDocOpDictSet,
				Flags: memd.SubdocFlagXattrPath,
				Path:  path,
				Value: value,
			},
			{
				Op:    memd.SubDocOpSetDoc,
				Value: []byte{},
			},
		},
		Expiry:         expiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(result *gocbcore.MutateInResult, err error) {
		ch <- extractMutateInErr(result, err)
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}

func CreateDocument(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	value []byte,
	flags uint32,
	expiry uint32,
) error {
	if agent == nil {
		return errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan error, 1)

	op, err := agent.Set(gocbcore.SetOptions{
		Key:            id,
		Value:          value,
		Flags:          flags,
		Deadline:       deadline,
		Expiry:         expiry,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(_ *gocbcore.StoreResult, err error) {
		ch <- err
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}

func UpdateDocument(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	value []byte,
	expiry uint32,
	cas *gocbcore.Cas,
) error {
	if agent == nil {
		return errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan error, 1)

	mutateInOptions := gocbcore.MutateInOptions{
		Key: id,
		Ops: []gocbcore.SubDocOp{
			{
				Op:    memd.SubDocOpSetDoc,
				Value: value,
			},
		},
		Expiry:         expiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}
	if cas != nil {
		mutateInOptions.Cas = *cas
	}
	op, err := agent.MutateIn(mutateInOptions, func(result *gocbcore.MutateInResult, err error) {
		ch <- extractMutateInErr(result, err)
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}

func DeleteDocument(ctx context.Context, agent *gocbcore.Agent, scopeName string, collectionName string, id []byte) error {
	if agent == nil {
		return errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan error, 1)

	op, err := agent.Delete(gocbcore.DeleteOptions{
		Key:            id,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(_ *gocbcore.DeleteResult, err error) {
		ch <- err
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}

func UpsertXattrs(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path string,
	value []byte,
	expiry uint32,
) error {
	if agent == nil {
		return errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan error, 1)

	op, err := agent.MutateIn(gocbcore.MutateInOptions{
		Key: id,
		Ops: []gocbcore.SubDocOp{
			{
				Op:    memd.SubDocOpDictSet,
				Flags: memd.SubdocFlagXattrPath,
				Path:  path,
				Value: value,
			},
		},
		Expiry:         expiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(result *gocbcore.MutateInResult, err error) {
		ch <- extractMutateInErr(result, err)
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}

func GetXattrs(
	ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path string,
) ([]byte, error) {
	if agent == nil {
		return nil, errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	errorCh := make(chan error, 1)
	documentCh := make(chan []byte, 1)

	op, err := agent.LookupIn(gocbcore.LookupInOptions{
		Key: id,
		Ops: []gocbcore.SubDocOp{
			{
				Op:    memd.SubDocOpGet,
				Flags: memd.SubdocFlagXattrPath,
				Path:  path,
			},
		},
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(result *gocbcore.LookupInResult, err error) {
		switch {
		case err != nil:
			documentCh <- nil
			errorCh <- err
		case result == nil || len(result.Ops) == 0:
			documentCh <- nil
			errorCh <- errors.New("empty lookup-in result")
		case result.Ops[0].Err != nil:
			documentCh <- nil
			errorCh <- result.Ops[0].Err
		default:
			documentCh <- result.Ops[0].Value
			errorCh <- nil
		}

		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return nil, err
	}

	document := <-documentCh
	err = <-errorCh

	return document, err
}

func Get(ctx context.Context, agent *gocbcore.Agent, scopeName string, collectionName string, id []byte) (*gocbcore.GetResult, error) {
	if agent == nil {
		return nil, errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	errorCh := make(chan error, 1)
	documentCh := make(chan *gocbcore.GetResult, 1)

	op, err := agent.Get(gocbcore.GetOptions{
		Key:            id,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(result *gocbcore.GetResult, err error) {
		if err == nil {
			documentCh <- result
		} else {
			documentCh <- nil
		}

		errorCh <- err
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return nil, err
	}

	document := <-documentCh
	err = <-errorCh

	return document, err
}

func CreatePath(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path []byte,
	value []byte,
	flags memd.SubdocDocFlag,
) error {
	if agent == nil {
		return errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan error, 1)

	op, err := agent.MutateIn(gocbcore.MutateInOptions{
		Key:   id,
		Flags: flags,
		Ops: []gocbcore.SubDocOp{
			{
				Op:    memd.SubDocOpDictSet,
				Value: value,
				Path:  string(path),
			},
		},
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(result *gocbcore.MutateInResult, err error) {
		ch <- extractMutateInErr(result, err)
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}

func DeletePath(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path []byte,
) error {
	if agent == nil {
		return errNilAgent
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan error, 1)

	op, err := agent.MutateIn(gocbcore.MutateInOptions{
		Key: id,
		Ops: []gocbcore.SubDocOp{
			{
				Op:   memd.SubDocOpDelete,
				Path: string(path),
			},
		},
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(result *gocbcore.MutateInResult, err error) {
		ch <- extractMutateInErr(result, err)
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}
