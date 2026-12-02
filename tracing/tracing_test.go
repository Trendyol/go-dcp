package tracing

import (
	"context"
	"sync"
	"testing"
	"time"
)

type recordingSpan struct {
	ctx        RequestSpanContext
	attributes map[string]interface{}
	events     []string
	ended      bool
}

func (s *recordingSpan) End()                                       { s.ended = true }
func (s *recordingSpan) Context() RequestSpanContext                { return s.ctx }
func (s *recordingSpan) AddEvent(name string, _ time.Time)          { s.events = append(s.events, name) }
func (s *recordingSpan) SetAttribute(key string, value interface{}) { s.attributes[key] = value }

type recordingTracer struct {
	mu    sync.Mutex
	spans []*recordingSpan
}

func (rt *recordingTracer) RequestSpan(parent RequestSpanContext, opName string) RequestSpan {
	span := &recordingSpan{
		ctx:        RequestSpanContext{RefCtx: parent.RefCtx, Value: opName},
		attributes: make(map[string]interface{}),
	}
	rt.mu.Lock()
	rt.spans = append(rt.spans, span)
	rt.mu.Unlock()
	return span
}

func resetGlobalTracer() {
	tracerCtx.mu.Lock()
	tracerCtx.tracer = &NoopTracer{}
	tracerCtx.mu.Unlock()
}

func TestNoopTracerAndSpan(t *testing.T) {
	tracer := &NoopTracer{}
	span := tracer.RequestSpan(RequestSpanContext{RefCtx: context.Background()}, "op")
	span.SetAttribute("k", "v")
	span.AddEvent("ev", time.Now())
	if span.Context().RefCtx == nil {
		t.Fatal("expected non-nil default noop span RefCtx")
	}
	span.End()
}

func TestRegisterRequestTracer(t *testing.T) {
	t.Cleanup(resetGlobalTracer)
	resetGlobalTracer()

	if err := RegisterRequestTracer(nil); err == nil {
		t.Fatal("expected error registering nil RequestTracer")
	}

	rt := &recordingTracer{}
	if err := RegisterRequestTracer(rt); err != nil {
		t.Fatalf("first RegisterRequestTracer failed: %v", err)
	}

	if err := RegisterRequestTracer(&recordingTracer{}); err == nil {
		t.Fatal("expected error on duplicate RegisterRequestTracer")
	}
}

type nilSpanTracer struct{}

func (*nilSpanTracer) RequestSpan(RequestSpanContext, string) RequestSpan { return nil }

func TestTracing_NilSafety(t *testing.T) {
	var nilTrace *Trace
	nilTrace.Finish()
	_ = nilTrace.RootContext()

	var nilTC *TracerComponent
	oth := nilTC.StartOpTelemeteryHandler("svc", "op", RequestSpanContext{}, nil)
	oth.Finish()

	tcNilSpan := &TracerComponent{tracer: &nilSpanTracer{}}
	oth2 := tcNilSpan.StartOpTelemeteryHandler("svc", "op", RequestSpanContext{Value: "v"}, nil)
	oth2.Finish()
	ltc := tcNilSpan.NewListenerTracerComponent(RequestSpanContext{})
	lt := ltc.InitializeListenerTrace("op", map[string]interface{}{"k": "v"})
	child := ltc.CreateListenerTrace(nil, "child", map[string]interface{}{"k": "v"})
	child.Finish()
	lt.Finish()
	var nilLT *listenerTracer
	nilLT.Finish()
	_ = nilLT.ParentContext()
	_ = nilLT.CreateChildTrace("x", nil)
}

func TestTraceStruct(t *testing.T) {
	fallbackCtx := RequestSpanContext{RefCtx: context.Background(), Value: "fallback"}
	nilTrace := &Trace{rsc: fallbackCtx}
	nilTrace.Finish()
	if got := nilTrace.RootContext(); got.Value != "fallback" {
		t.Fatalf("RootContext() = %v, want fallback", got.Value)
	}

	span := &recordingSpan{ctx: RequestSpanContext{Value: "span-ctx"}, attributes: map[string]interface{}{}}
	tr := &Trace{rsc: fallbackCtx, rs: span}
	if got := tr.RootContext(); got.Value != "span-ctx" {
		t.Fatalf("RootContext() = %v, want span-ctx", got.Value)
	}
	tr.Finish()
	if !span.ended {
		t.Fatal("expected span to be ended")
	}
}

func TestTracerComponent_OpAndListenerTraces(t *testing.T) {
	t.Cleanup(resetGlobalTracer)
	resetGlobalTracer()

	rt := &recordingTracer{}
	if err := RegisterRequestTracer(rt); err != nil {
		t.Fatal(err)
	}

	tc := NewTracerComponent()
	labels := NewObserverLabels(7, map[uint32]string{1: "col1"})
	parentCtx := RequestSpanContext{RefCtx: context.Background(), Value: "payload"}

	oth := tc.StartOpTelemeteryHandler("svc", "mutation", parentCtx, labels)
	if oth.StartTime().IsZero() {
		t.Fatal("expected non-zero StartTime")
	}
	opRootCtx := oth.RootContext()
	if opRootCtx.Value != "mutation" {
		t.Fatalf("opRootCtx.Value = %v, want mutation", opRootCtx.Value)
	}

	ltc := tc.NewListenerTracerComponent(opRootCtx)
	parentTrace := ltc.InitializeListenerTrace("consume", map[string]interface{}{"k1": "v1"})
	if parentTrace.ParentContext().Value != "consume" {
		t.Fatalf("parentTrace.ParentContext().Value = %v, want consume", parentTrace.ParentContext().Value)
	}

	childTrace := parentTrace.CreateChildTrace("child", map[string]interface{}{"k2": 2})
	if childTrace.ParentContext().Value != "child" {
		t.Fatalf("childTrace.ParentContext().Value = %v, want child", childTrace.ParentContext().Value)
	}

	childTrace.Finish()
	parentTrace.Finish()
	oth.Finish()

	if len(rt.spans) != 3 {
		t.Fatalf("expected 3 spans, got %d", len(rt.spans))
	}
	for i, s := range rt.spans {
		if !s.ended {
			t.Errorf("span %d was not ended", i)
		}
	}
	if rt.spans[0].attributes["vb_id"] != uint16(7) {
		t.Errorf("unexpected vb_id attr: %v", rt.spans[0].attributes["vb_id"])
	}
}

func TestNilSpanFallbacks(t *testing.T) {
	parentCtx := RequestSpanContext{Value: "parent"}

	ot := &opTracer{parentContext: parentCtx}
	if got := ot.RootContext(); got.Value != "parent" {
		t.Fatalf("opTracer.RootContext() = %v, want parent", got.Value)
	}
	ot.Finish()

	lt := &listenerTracer{parentContext: parentCtx}
	if got := lt.ParentContext(); got.Value != "parent" {
		t.Fatalf("listenerTracer.ParentContext() = %v, want parent", got.Value)
	}
	lt.Finish()
}

func TestTracerComponent_ConcurrentAccess(t *testing.T) {
	t.Cleanup(resetGlobalTracer)
	resetGlobalTracer()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 30 {
				tc := NewTracerComponent()
				oth := tc.StartOpTelemeteryHandler(
					"svc",
					"op",
					RequestSpanContext{RefCtx: context.Background()},
					NewObserverLabels(1, nil),
				)
				oth.Finish()
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = RegisterRequestTracer(&recordingTracer{})
	}()

	wg.Wait()
}

func TestTracerComponent_IsNoopAndZeroAllocFastPath(t *testing.T) {
	t.Cleanup(resetGlobalTracer)
	resetGlobalTracer()

	var nilTC *TracerComponent
	if !nilTC.IsNoop() {
		t.Fatal("expected nil TracerComponent to report IsNoop=true")
	}

	noopTC := NewTracerComponent()
	if !noopTC.IsNoop() {
		t.Fatal("expected default TracerComponent to report IsNoop=true")
	}

	allocs := testing.AllocsPerRun(50, func() {
		oth := noopTC.StartOpTelemeteryHandler("svc", "op", RequestSpanContext{}, nil)
		ltc := noopTC.NewListenerTracerComponent(oth.RootContext())
		if ltc == nil {
			t.Fatal("expected non-nil noop ListenerTracerComponent")
		}
		oth.Finish()
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run for noop tracing fast path, got %.2f", allocs)
	}

	rt := &recordingTracer{}
	if err := RegisterRequestTracer(rt); err != nil {
		t.Fatal(err)
	}
	activeTC := NewTracerComponent()
	if activeTC.IsNoop() {
		t.Fatal("expected active TracerComponent to report IsNoop=false")
	}
}

func TestTracer_NilAndNoopEdgeBranches(t *testing.T) {
	t.Cleanup(resetGlobalTracer)

	// Nil global tracer returns defaultNoopTracerComponent.
	tracerCtx.mu.Lock()
	tracerCtx.tracer = nil
	tracerCtx.mu.Unlock()
	tc := NewTracerComponent()
	if !tc.IsNoop() {
		t.Fatal("expected noop component when global tracer is nil")
	}

	// Nil TracerComponent.getTracer falls back to defaultNoopTracer.
	var nilTC *TracerComponent
	if got := nilTC.getTracer(); got != defaultNoopTracer {
		t.Fatalf("expected defaultNoopTracer, got %T", got)
	}
	if got := (&TracerComponent{}).getTracer(); got != defaultNoopTracer {
		t.Fatalf("expected defaultNoopTracer for empty component, got %T", got)
	}

	// Exercise noopSpan methods directly.
	var ns noopSpan
	ns.SetAttribute("k", "v")
	ns.AddEvent("ev", time.Now())
	ns.End()
	_ = ns.Context()

	// Exercise nil opTracer.RootContext and ResponseValueRecord.
	var nilOp *opTracer
	if got := nilOp.RootContext(); got != (RequestSpanContext{}) {
		t.Fatalf("expected empty context from nil opTracer, got %+v", got)
	}
	tc.ResponseValueRecord("svc", "op", time.Now())
}
