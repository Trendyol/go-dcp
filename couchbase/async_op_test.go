package couchbase

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

type fakePendingOp struct {
	canceled atomic.Bool
}

func (f *fakePendingOp) Cancel() {
	f.canceled.Store(true)
}

func TestAsyncOp_WaitError(t *testing.T) {
	opm := NewAsyncOp(context.Background())
	wantErr := errors.New("dispatch failed")
	if err := opm.Wait(&fakePendingOp{}, wantErr); !errors.Is(err, wantErr) {
		t.Fatalf("Wait() = %v, want %v", err, wantErr)
	}
}

func TestAsyncOp_Resolve(t *testing.T) {
	opm := NewAsyncOp(context.Background())
	pending := &fakePendingOp{}

	go func() {
		time.Sleep(5 * time.Millisecond)
		opm.Resolve()
	}()

	if err := opm.Wait(pending, nil); err != nil {
		t.Fatalf("Wait() unexpected error: %v", err)
	}
	if pending.canceled.Load() {
		t.Fatal("expected op not to be canceled")
	}
}

func TestAsyncOp_ContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	opm := NewAsyncOp(ctx)
	pending := &fakePendingOp{}

	go func() {
		time.Sleep(5 * time.Millisecond)
		cancel()
	}()

	err := opm.Wait(pending, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait() = %v, want context.Canceled", err)
	}
	if !pending.canceled.Load() {
		t.Fatal("expected pending op to be canceled on ctx done")
	}
}

func TestAsyncOp_ResolveIdempotentAndDocOpHelpers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	opm := NewAsyncOp(ctx)
	opm.Resolve()
	opm.Resolve() // second Resolve must never block

	// Even if ctx is canceled right after Resolve, Wait returns nil when signal wins.
	if err := opm.Wait(&fakePendingOp{}, nil); err != nil {
		t.Fatalf("Wait() after Resolve = %v, want nil", err)
	}
	cancel()

	// Nil PendingOp on canceled ctx must not panic.
	opm2 := NewAsyncOp(ctx)
	if err := opm2.Wait(nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait(nil) = %v, want context.Canceled", err)
	}

	// Already-resolved signal wins over an already-canceled context without calling op.Cancel().
	opm3 := NewAsyncOp(ctx)
	opm3.Resolve()
	op3 := &fakePendingOp{}
	if err := opm3.Wait(op3, nil); err != nil {
		t.Fatalf("Wait(resolved+canceled) = %v, want nil", err)
	}
	if op3.canceled.Load() {
		t.Fatal("expected op.Cancel() not to be called when already resolved")
	}

	// doc_op nil agent guards & helpers.
	if err := CreateDocument(context.Background(), nil, "", "", nil, nil, 0, 0); !errors.Is(err, errNilAgent) {
		t.Fatalf("CreateDocument nil agent = %v", err)
	}
	if err := UpdateDocument(context.Background(), nil, "", "", nil, nil, 0, nil); !errors.Is(err, errNilAgent) {
		t.Fatalf("UpdateDocument nil agent = %v", err)
	}
	if err := DeleteDocument(context.Background(), nil, "", "", nil); !errors.Is(err, errNilAgent) {
		t.Fatalf("DeleteDocument nil agent = %v", err)
	}
	if err := UpsertXattrs(context.Background(), nil, "", "", nil, "", nil, 0); !errors.Is(err, errNilAgent) {
		t.Fatalf("UpsertXattrs nil agent = %v", err)
	}
	if _, err := GetXattrs(context.Background(), nil, "", "", nil, ""); !errors.Is(err, errNilAgent) {
		t.Fatalf("GetXattrs nil agent = %v", err)
	}
	if _, err := Get(context.Background(), nil, "", "", nil); !errors.Is(err, errNilAgent) {
		t.Fatalf("Get nil agent = %v", err)
	}
	if err := CreatePath(context.Background(), nil, "", "", nil, nil, nil, 0); !errors.Is(err, errNilAgent) {
		t.Fatalf("CreatePath nil agent = %v", err)
	}
	if dl := resolveDocOpDeadline(context.Background()); dl.IsZero() {
		t.Fatal("expected non-zero default deadline")
	}
	var nilCtx context.Context
	if dl := resolveDocOpDeadline(nilCtx); dl.IsZero() {
		t.Fatal("expected non-zero default deadline for nil ctx")
	}
	nilCtxOp := NewAsyncOp(nilCtx)
	nilCtxOp.Resolve()
	if err := nilCtxOp.Wait(nil, nil); err != nil {
		t.Fatalf("NewAsyncOp(nil) failed: %v", err)
	}
	if err := CreateXattrs(nilCtx, nil, "", "", nil, "", nil, 0); !errors.Is(err, errNilAgent) {
		t.Fatalf("CreateXattrs nil agent = %v", err)
	}
	subErr := errors.New("subdoc err")
	if err := extractMutateInErr(&gocbcore.MutateInResult{Ops: []gocbcore.SubDocResult{{}, {Err: subErr}}}, nil); !errors.Is(err, subErr) {
		t.Fatalf("extractMutateInErr = %v, want %v", err, subErr)
	}
}
