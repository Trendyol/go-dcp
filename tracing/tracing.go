package tracing

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var tracerCtx = tracerContext{tracer: &NoopTracer{}}

type tracerContext struct {
	tracer RequestTracer
	mu     sync.RWMutex
}

func RegisterRequestTracer(requestTracer RequestTracer) error {
	if requestTracer == nil {
		return errors.New("request tracer cannot be nil")
	}

	tracerCtx.mu.Lock()
	defer tracerCtx.mu.Unlock()

	if _, ok := tracerCtx.tracer.(*NoopTracer); ok {
		tracerCtx.tracer = requestTracer
		return nil
	}

	return fmt.Errorf("RequestTracer already registered %T", tracerCtx.tracer)
}

type RequestTracer interface {
	RequestSpan(parentContext RequestSpanContext, operationName string) RequestSpan
}

type RequestSpanContext struct {
	RefCtx context.Context
	Value  interface{}
}

type RequestSpan interface {
	End()
	Context() RequestSpanContext
	AddEvent(name string, timestamp time.Time)

	SetAttribute(key string, value interface{})
}

type noopSpan struct{}

var (
	defaultNoopSpanContext        = RequestSpanContext{RefCtx: context.TODO(), Value: nil}
	defaultNoopSpan               = noopSpan{}
	defaultNoopTracer             = &NoopTracer{}
	defaultNoopTracerComponent    = &TracerComponent{tracer: defaultNoopTracer, noop: true}
	defaultNoopListenerTracerComp = &listenerTracerComponent{
		tracerComponent: defaultNoopTracerComponent,
		opContext:       defaultNoopSpanContext,
	}
	defaultNoopOpTracer = &opTracer{
		parentContext: defaultNoopSpanContext,
		opSpan:        defaultNoopSpan,
	}
	defaultNoopOpTelemetryHandler = &opTelemetryHandler{
		tracer: defaultNoopOpTracer,
	}
)

type NoopTracer struct{}

// RequestSpan creates a new RequestSpan.
func (tracer *NoopTracer) RequestSpan(parentContext RequestSpanContext, operationName string) RequestSpan {
	return defaultNoopSpan
}

// End completes the span.
func (span noopSpan) End() {
}

// Context returns the RequestSpanContext for this span.
func (span noopSpan) Context() RequestSpanContext {
	return defaultNoopSpanContext
}

// SetAttribute adds an attribute to this span.
func (span noopSpan) SetAttribute(key string, value interface{}) {
}

// AddEvent adds an event to this span.
func (span noopSpan) AddEvent(key string, timestamp time.Time) {
}

type Trace struct {
	rsc RequestSpanContext
	rs  RequestSpan
}

func (t *Trace) Finish() {
	if t != nil && t.rs != nil {
		t.rs.End()
	}
}

func (t *Trace) RootContext() RequestSpanContext {
	if t == nil {
		return RequestSpanContext{}
	}
	if t.rs != nil {
		return t.rs.Context()
	}
	return t.rsc
}

type ObserverLabels struct {
	collectionIDs map[uint32]string
	vbID          uint16
}

func NewObserverLabels(vbID uint16, collectionIDs map[uint32]string) *ObserverLabels {
	return &ObserverLabels{vbID: vbID, collectionIDs: collectionIDs}
}

type TracerComponent struct {
	tracer RequestTracer
	noop   bool
}

func NewTracerComponent() *TracerComponent {
	tracerCtx.mu.RLock()
	requestTracer := tracerCtx.tracer
	tracerCtx.mu.RUnlock()
	if requestTracer == nil {
		return defaultNoopTracerComponent
	}
	if _, ok := requestTracer.(*NoopTracer); ok {
		return defaultNoopTracerComponent
	}
	return &TracerComponent{
		tracer: requestTracer,
	}
}

// IsNoop reports whether this TracerComponent delegates to NoopTracer (or is nil).
func (tc *TracerComponent) IsNoop() bool {
	if tc == nil || tc.tracer == nil || tc.noop {
		return true
	}
	_, ok := tc.tracer.(*NoopTracer)
	return ok
}

func (tc *TracerComponent) getTracer() RequestTracer {
	if tc == nil || tc.tracer == nil {
		return defaultNoopTracer
	}
	return tc.tracer
}

func (tc *TracerComponent) StartOpTelemeteryHandler(
	service string,
	operation string,
	traceContext RequestSpanContext,
	observerLabels *ObserverLabels,
) *opTelemetryHandler {
	if tc.IsNoop() {
		return defaultNoopOpTelemetryHandler
	}
	return &opTelemetryHandler{
		tc:        tc,
		tracer:    tc.createOpTrace(operation, traceContext, observerLabels),
		service:   service,
		operation: operation,
		start:     time.Now(),
	}
}

func (tc *TracerComponent) createOpTrace(
	operationName string,
	parentContext RequestSpanContext,
	observerLabels *ObserverLabels,
) *opTracer {
	opSpan := tc.getTracer().RequestSpan(parentContext, operationName)
	if opSpan != nil {
		if parentContext.Value != nil {
			opSpan.SetAttribute("op.attributes", parentContext.Value)
		}
		if observerLabels != nil {
			opSpan.SetAttribute("vb_id", observerLabels.vbID)
			opSpan.SetAttribute("collection_ids", observerLabels.collectionIDs)
		}
	}

	return &opTracer{
		parentContext: parentContext,
		opSpan:        opSpan,
	}
}

type ListenerTracerComponent interface {
	InitializeListenerTrace(operationName string, attributes map[string]interface{}) *listenerTracer
	CreateListenerTrace(trace *listenerTracer, operationName string, attributes map[string]interface{}) *listenerTracer
}

type listenerTracerComponent struct {
	tracerComponent *TracerComponent
	opContext       RequestSpanContext
}

func (tc *TracerComponent) NewListenerTracerComponent(opTracerContext RequestSpanContext) ListenerTracerComponent {
	if tc.IsNoop() && opTracerContext.Value == nil &&
		(opTracerContext.RefCtx == nil || opTracerContext.RefCtx == defaultNoopSpanContext.RefCtx) {
		return defaultNoopListenerTracerComp
	}
	return &listenerTracerComponent{
		tracerComponent: tc,
		opContext:       opTracerContext,
	}
}

func (tc *listenerTracerComponent) InitializeListenerTrace(
	operationName string,
	attributes map[string]interface{},
) *listenerTracer {
	listenerSpan := tc.tracerComponent.getTracer().RequestSpan(tc.opContext, operationName)

	parentCtx := tc.opContext
	if listenerSpan != nil {
		for key, value := range attributes {
			listenerSpan.SetAttribute(key, value)
		}
		parentCtx = listenerSpan.Context()
	}

	return &listenerTracer{
		listenerTracerComponent: tc,
		parentContext:           parentCtx,
		span:                    listenerSpan,
	}
}

func (tc *listenerTracerComponent) CreateListenerTrace(
	trace *listenerTracer,
	operationName string,
	attributes map[string]interface{},
) *listenerTracer {
	parentCtx := tc.opContext
	if trace != nil {
		parentCtx = trace.parentContext
	}
	listenerSpan := tc.tracerComponent.getTracer().RequestSpan(parentCtx, operationName)

	nextParentCtx := parentCtx
	if listenerSpan != nil {
		for key, value := range attributes {
			listenerSpan.SetAttribute(key, value)
		}
		nextParentCtx = listenerSpan.Context()
	}

	return &listenerTracer{
		listenerTracerComponent: tc,
		parentContext:           nextParentCtx,
		span:                    listenerSpan,
	}
}

type opTracer struct {
	parentContext RequestSpanContext
	opSpan        RequestSpan
}

func (tracer *opTracer) Finish() {
	if tracer != nil && tracer.opSpan != nil {
		tracer.opSpan.End()
	}
}

func (tracer *opTracer) RootContext() RequestSpanContext {
	if tracer == nil {
		return RequestSpanContext{}
	}
	if tracer.opSpan != nil {
		return tracer.opSpan.Context()
	}

	return tracer.parentContext
}

type ListenerTrace interface {
	CreateChildTrace(operationName string, attributes map[string]interface{}) *listenerTracer
	Finish()
	ParentContext() RequestSpanContext
}

type listenerTracer struct {
	listenerTracerComponent ListenerTracerComponent
	parentContext           RequestSpanContext
	span                    RequestSpan
}

func (tracer *listenerTracer) CreateChildTrace(operationName string, attributes map[string]interface{}) *listenerTracer {
	if tracer == nil || tracer.listenerTracerComponent == nil {
		return &listenerTracer{}
	}
	return tracer.listenerTracerComponent.CreateListenerTrace(tracer, operationName, attributes)
}

func (tracer *listenerTracer) Finish() {
	if tracer != nil && tracer.span != nil {
		tracer.span.End()
	}
}

func (tracer *listenerTracer) ParentContext() RequestSpanContext {
	if tracer == nil {
		return RequestSpanContext{}
	}
	if tracer.span != nil {
		return tracer.span.Context()
	}

	return tracer.parentContext
}

type opTelemetryHandler struct {
	start     time.Time
	tc        *TracerComponent
	tracer    *opTracer
	service   string
	operation string
}

func (oth *opTelemetryHandler) RootContext() RequestSpanContext {
	return oth.tracer.RootContext()
}

func (oth *opTelemetryHandler) StartTime() time.Time {
	return oth.start
}

func (oth *opTelemetryHandler) Finish() {
	oth.tracer.Finish()
	if oth.tc != nil {
		oth.tc.ResponseValueRecord(oth.service, oth.operation, oth.start)
	}
}

func (tc *TracerComponent) ResponseValueRecord(service, operation string, start time.Time) {
}
