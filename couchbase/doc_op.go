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
	errNilAgent              = errors.New("couchbase agent is nil")
	createDocumentFn         = CreateDocument
	setDocumentWithCasFn     = SetDocumentWithCas
	addDocumentWithCasFn     = AddDocumentWithCas
	replaceDocumentWithCasFn = ReplaceDocumentWithCas
	updateDocumentFn         = UpdateDocument
	deleteDocumentFn         = DeleteDocument
	deleteDocumentWithCasFn  = DeleteDocumentWithCas
	addXattrsWithCasFn       = AddXattrsWithCas
	upsertXattrsWithCasFn    = UpsertXattrsWithCas
	getXattrsWithCasFn       = GetXattrsWithCas
	getDocumentFn            = Get
	createPathFn             = CreatePath
	deletePathFn             = DeletePath
	deletePathsWithCasFn     = DeletePathsWithCas
)

type casOpOutcome struct {
	cas gocbcore.Cas
	err error
}

func checkDocOpPreconditions(ctx context.Context, agent *gocbcore.Agent) error {
	if agent == nil {
		return errNilAgent
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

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

// AddDocument atomically creates a new document only if the key does not exist
// (CmdAdd), so concurrent creators receive ErrDocumentExists instead of
// overwriting an existing document or wiping its XATTRs.
func AddDocument(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	value []byte,
	flags uint32,
	expiry uint32,
) error {
	_, err := AddDocumentWithCas(ctx, agent, scopeName, collectionName, id, value, flags, expiry)
	return err
}

func runStoreOpWithCas(
	ctx context.Context,
	agent *gocbcore.Agent,
	invoke func(deadline time.Time, cb gocbcore.StoreCallback) (gocbcore.PendingOp, error),
) (gocbcore.Cas, error) {
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return 0, err
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan casOpOutcome, 1)

	op, err := invoke(deadline, func(result *gocbcore.StoreResult, err error) {
		var nextCas gocbcore.Cas
		if result != nil {
			nextCas = result.Cas
		}
		ch <- casOpOutcome{cas: nextCas, err: err}
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return 0, err
	}

	out := <-ch
	return out.cas, out.err
}

// AddDocumentWithCas atomically creates a new document only if the key does not
// exist (CmdAdd) and returns the created document's CAS.
func AddDocumentWithCas(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	value []byte,
	flags uint32,
	expiry uint32,
) (gocbcore.Cas, error) {
	return runStoreOpWithCas(ctx, agent, func(deadline time.Time, cb gocbcore.StoreCallback) (gocbcore.PendingOp, error) {
		return agent.Add(gocbcore.AddOptions{
			Key:            id,
			Value:          value,
			Flags:          flags,
			Deadline:       deadline,
			Expiry:         expiry,
			ScopeName:      scopeName,
			CollectionName: collectionName,
			RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
		}, cb)
	})
}

// ReplaceDocumentWithCas atomically replaces an existing document when its CAS
// matches cas and returns the updated document's CAS.
func ReplaceDocumentWithCas(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	value []byte,
	flags uint32,
	expiry uint32,
	cas gocbcore.Cas,
) (gocbcore.Cas, error) {
	return runStoreOpWithCas(ctx, agent, func(deadline time.Time, cb gocbcore.StoreCallback) (gocbcore.PendingOp, error) {
		return agent.Replace(gocbcore.ReplaceOptions{
			Key:            id,
			Value:          value,
			Flags:          flags,
			Cas:            cas,
			Deadline:       deadline,
			Expiry:         expiry,
			ScopeName:      scopeName,
			CollectionName: collectionName,
			RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
		}, cb)
	})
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
	_, err := SetDocumentWithCas(ctx, agent, scopeName, collectionName, id, value, flags, expiry)
	return err
}

// SetDocumentWithCas upserts a document unconditionally (CmdSet) and returns its new CAS.
func SetDocumentWithCas(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	value []byte,
	flags uint32,
	expiry uint32,
) (gocbcore.Cas, error) {
	return runStoreOpWithCas(ctx, agent, func(deadline time.Time, cb gocbcore.StoreCallback) (gocbcore.PendingOp, error) {
		return agent.Set(gocbcore.SetOptions{
			Key:            id,
			Value:          value,
			Flags:          flags,
			Deadline:       deadline,
			Expiry:         expiry,
			ScopeName:      scopeName,
			CollectionName: collectionName,
			RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
		}, cb)
	})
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
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return err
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
	return DeleteDocumentWithCas(ctx, agent, scopeName, collectionName, id, 0)
}

// DeleteDocumentWithCas deletes id guarded by cas (when non-zero).
func DeleteDocumentWithCas(
	ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	cas gocbcore.Cas,
) error {
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return err
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan error, 1)

	op, err := agent.Delete(gocbcore.DeleteOptions{
		Key:            id,
		Cas:            cas,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(_ *gocbcore.DeleteResult, err error) {
		select {
		case ch <- err:
		default:
		}
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return err
	}

	return <-ch
}

// AddXattrsWithCas atomically creates a new document containing the given XATTR
// path using SubdocDocFlagAddDoc, returning ErrDocumentExists if id already exists.
func AddXattrsWithCas(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path string,
	value []byte,
	expiry uint32,
) (gocbcore.Cas, error) {
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return 0, err
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan casOpOutcome, 1)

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
		},
		Expiry:         expiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(result *gocbcore.MutateInResult, err error) {
		var nextCas gocbcore.Cas
		if result != nil {
			nextCas = result.Cas
		}
		select {
		case ch <- casOpOutcome{cas: nextCas, err: extractMutateInErr(result, err)}:
		default:
		}
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return 0, err
	}

	out := <-ch
	return out.cas, out.err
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
	_, err := UpsertXattrsWithCas(ctx, agent, scopeName, collectionName, id, path, value, expiry, 0)
	return err
}

// UpsertXattrsWithCas sets an XATTR path on id guarded by cas (when non-zero)
// and returns the updated document's CAS.
func UpsertXattrsWithCas(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path string,
	value []byte,
	expiry uint32,
	cas gocbcore.Cas,
) (gocbcore.Cas, error) {
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return 0, err
	}

	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan casOpOutcome, 1)

	op, err := agent.MutateIn(gocbcore.MutateInOptions{
		Key: id,
		Cas: cas,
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
		var nextCas gocbcore.Cas
		if result != nil {
			nextCas = result.Cas
		}
		ch <- casOpOutcome{cas: nextCas, err: extractMutateInErr(result, err)}
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return 0, err
	}

	out := <-ch
	return out.cas, out.err
}

func GetXattrs(
	ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path string,
) ([]byte, error) {
	val, _, err := GetXattrsWithCas(ctx, agent, scopeName, collectionName, id, path)
	return val, err
}

// GetXattrsWithCas fetches an XATTR path on id along with the document's CAS.
// If the document exists but the path is missing, the returned CAS is still populated.
func GetXattrsWithCas(
	ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	path string,
) ([]byte, gocbcore.Cas, error) {
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return nil, 0, err
	}

	type lookupOutcome struct {
		val []byte
		cas gocbcore.Cas
		err error
	}
	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan lookupOutcome, 1)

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
		var docCas gocbcore.Cas
		if result != nil {
			docCas = result.Cas
		}
		switch {
		case err != nil:
			ch <- lookupOutcome{cas: docCas, err: err}
		case result == nil || len(result.Ops) == 0:
			ch <- lookupOutcome{cas: docCas, err: errors.New("empty lookup-in result")}
		case result.Ops[0].Err != nil:
			ch <- lookupOutcome{cas: docCas, err: result.Ops[0].Err}
		default:
			ch <- lookupOutcome{val: result.Ops[0].Value, cas: docCas}
		}

		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return nil, 0, err
	}

	out := <-ch
	return out.val, out.cas, out.err
}

func Get(ctx context.Context, agent *gocbcore.Agent, scopeName string, collectionName string, id []byte) (*gocbcore.GetResult, error) {
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return nil, err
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
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return err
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
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return err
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

// DeletePathsWithCas deletes up to 16 subdoc paths atomically under the given
// CAS so stale membership monitors cannot prune a member that already refreshed
// its heartbeat or re-registered.
func DeletePathsWithCas(ctx context.Context,
	agent *gocbcore.Agent,
	scopeName string,
	collectionName string,
	id []byte,
	paths []string,
	cas gocbcore.Cas,
) (gocbcore.Cas, error) {
	if len(paths) == 0 {
		return cas, nil
	}
	if err := checkDocOpPreconditions(ctx, agent); err != nil {
		return 0, err
	}

	ops := make([]gocbcore.SubDocOp, len(paths))
	for i, p := range paths {
		ops[i] = gocbcore.SubDocOp{
			Op:   memd.SubDocOpDelete,
			Path: p,
		}
	}

	type mutateOutcome struct {
		cas gocbcore.Cas
		err error
	}
	opm := NewAsyncOp(ctx)
	deadline := resolveDocOpDeadline(ctx)
	ch := make(chan mutateOutcome, 1)

	op, err := agent.MutateIn(gocbcore.MutateInOptions{
		Key:            id,
		Cas:            cas,
		Ops:            ops,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, func(result *gocbcore.MutateInResult, err error) {
		var nextCas gocbcore.Cas
		if result != nil {
			nextCas = result.Cas
		}
		ch <- mutateOutcome{cas: nextCas, err: extractMutateInErr(result, err)}
		opm.Resolve()
	})

	err = opm.Wait(op, err)
	if err != nil {
		return 0, err
	}

	out := <-ch
	return out.cas, out.err
}
