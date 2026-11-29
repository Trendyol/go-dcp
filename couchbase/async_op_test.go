package couchbase

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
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
