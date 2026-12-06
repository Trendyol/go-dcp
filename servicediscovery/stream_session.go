package servicediscovery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
)

const (
	closeNotifyTimeout       = 100 * time.Millisecond
	maxConcurrentSessionReqs = 32
)

var errSessionClosed = errors.New("grpc bidi session is closed")

type grpcMessageStream interface {
	SendMsg(m any) error
	RecvMsg(m any) error
}

// bidiSession multiplexes concurrent request/response exchanges in both
// directions over a single gRPC bi-directional stream.
type bidiSession struct {
	stream        grpcMessageStream
	cancel        context.CancelFunc
	onRequest     func(s *bidiSession, req *sessionMessage) *sessionMessage
	onClose       func(s *bidiSession)
	pending       map[uint64]chan *sessionMessage
	handlerSem    chan struct{}
	closedCh      chan struct{}
	readDoneCh    chan struct{}
	closeErr      error
	nextReqID     atomic.Uint64
	sendMu        sync.Mutex
	pendingMu     sync.Mutex
	closeErrMu    sync.Mutex
	handlerWg     sync.WaitGroup
	closeOnce     sync.Once
	closed        atomic.Bool
	closeNotified atomic.Bool
	sendClosed    bool
}

func newBidiSession(
	stream grpcMessageStream,
	cancel context.CancelFunc,
	onRequest func(s *bidiSession, req *sessionMessage) *sessionMessage,
	onClose func(s *bidiSession),
) *bidiSession {
	return &bidiSession{
		stream:     stream,
		cancel:     cancel,
		onRequest:  onRequest,
		onClose:    onClose,
		pending:    make(map[uint64]chan *sessionMessage),
		handlerSem: make(chan struct{}, maxConcurrentSessionReqs),
		closedCh:   make(chan struct{}),
		readDoneCh: make(chan struct{}),
	}
}

func (s *bidiSession) start() {
	go s.readLoop()
}

// runReadLoop drives RecvMsg synchronously until the stream terminates and
// drains all in-flight request handlers before returning (required by gRPC's
// ServerStream lifetime rules).
func (s *bidiSession) runReadLoop() {
	s.readLoop()
	s.handlerWg.Wait()
	s.sendMu.Lock()
	s.sendClosed = true
	s.sendMu.Unlock()
}

func (s *bidiSession) closeWithNotify(err error) {
	// Best-effort close notification without blocking shutdown/failover on a stalled peer:
	// wait up to closeNotifyTimeout for sendMu and SendMsg so brief response contention does
	// not drop the close frame, while always running s.close(err) promptly on a wedged peer.
	if s.closeNotified.CompareAndSwap(false, true) && !s.closed.Load() {
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.sendMu.Lock()
			defer s.sendMu.Unlock()
			if !s.closed.Load() && !s.sendClosed {
				_ = s.stream.SendMsg(&sessionMessage{Kind: messageKindClose})
			}
		}()
		timer := time.NewTimer(closeNotifyTimeout)
		select {
		case <-done:
			timer.Stop()
		case <-timer.C:
		}
	}
	s.close(err)
}

func (s *bidiSession) isClosed() bool {
	return s.closed.Load()
}

func (s *bidiSession) getCloseErr() error {
	s.closeErrMu.Lock()
	err := s.closeErr
	s.closeErrMu.Unlock()
	if err != nil {
		return err
	}
	return errSessionClosed
}

func (s *bidiSession) close(err error) {
	ran := false
	s.closeOnce.Do(func() {
		ran = true
		s.closed.Store(true)
		s.closeErrMu.Lock()
		if err != nil {
			s.closeErr = err
		} else {
			s.closeErr = errSessionClosed
		}
		s.closeErrMu.Unlock()

		if s.cancel != nil {
			s.cancel()
		}
		close(s.closedCh)

		s.pendingMu.Lock()
		for id, ch := range s.pending {
			delete(s.pending, id)
			close(ch)
		}
		s.pendingMu.Unlock()
	})
	if ran && s.onClose != nil {
		s.onClose(s)
	}
}

func (s *bidiSession) send(msg *sessionMessage) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if s.closed.Load() || s.sendClosed {
		return s.getCloseErr()
	}
	return s.stream.SendMsg(msg)
}

func (s *bidiSession) sendWithContext(ctx context.Context, msg *sessionMessage) error {
	if s.closed.Load() {
		return s.getCloseErr()
	}
	if ctx == nil {
		return s.send(msg)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- s.send(msg)
	}()
	select {
	case err := <-errCh:
		return err
	case <-s.closedCh:
		return s.getCloseErr()
	case <-ctx.Done():
		s.close(ctx.Err())
		return ctx.Err()
	}
}

func (s *bidiSession) removePending(id uint64) {
	s.pendingMu.Lock()
	delete(s.pending, id)
	s.pendingMu.Unlock()
}

func (s *bidiSession) request(ctx context.Context, req *sessionMessage, opName string) (*sessionMessage, error) {
	if s.closed.Load() {
		return nil, s.getCloseErr()
	}

	reqID := s.nextReqID.Add(1)
	req.RequestID = reqID
	respCh := make(chan *sessionMessage, 1)

	s.pendingMu.Lock()
	if s.closed.Load() {
		s.pendingMu.Unlock()
		return nil, s.getCloseErr()
	}
	s.pending[reqID] = respCh
	s.pendingMu.Unlock()

	sendErrCh := make(chan error, 1)
	go func() {
		sendErrCh <- s.send(req)
	}()

	select {
	case err := <-sendErrCh:
		if err != nil {
			s.removePending(reqID)
			s.close(err)
			return nil, err
		}
	case <-s.closedCh:
		s.removePending(reqID)
		return nil, s.getCloseErr()
	case <-ctx.Done():
		s.removePending(reqID)
		var timeoutErr error
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			timeoutErr = fmt.Errorf("%w: %s", errRPCTimeout, opName)
		} else {
			timeoutErr = ctx.Err()
		}
		// Close the session to unblock the stuck SendMsg on a stalled peer.
		s.close(timeoutErr)
		return nil, timeoutErr
	}

	select {
	case resp, ok := <-respCh:
		if !ok || resp == nil {
			return nil, s.getCloseErr()
		}
		return resp, nil
	case <-s.closedCh:
		s.removePending(reqID)
		return nil, s.getCloseErr()
	case <-ctx.Done():
		s.removePending(reqID)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %s", errRPCTimeout, opName)
		}
		return nil, ctx.Err()
	}
}

func (s *bidiSession) readLoop() {
	defer close(s.readDoneCh)
	for {
		msg := new(sessionMessage)
		if err := s.stream.RecvMsg(msg); err != nil {
			if errors.Is(err, io.EOF) {
				s.close(io.EOF)
			} else {
				s.close(err)
			}
			return
		}
		if s.closed.Load() {
			return
		}

		if msg.Kind == messageKindClose {
			s.close(io.EOF)
			return
		}

		if msg.Kind.isResponse() {
			s.pendingMu.Lock()
			ch, ok := s.pending[msg.RequestID]
			if ok {
				delete(s.pending, msg.RequestID)
			}
			s.pendingMu.Unlock()
			if ok {
				ch <- msg
			}
			continue
		}

		if s.onRequest == nil {
			continue
		}

		select {
		case s.handlerSem <- struct{}{}:
		case <-s.closedCh:
			return
		}
		s.handlerWg.Add(1)
		go func(req *sessionMessage) {
			defer func() {
				<-s.handlerSem
				s.handlerWg.Done()
			}()
			resp := s.onRequest(s, req)
			if resp == nil {
				return
			}
			resp.RequestID = req.RequestID
			if err := s.send(resp); err != nil {
				s.close(err)
			}
		}(msg)
	}
}

var (
	_ grpcMessageStream = grpc.ClientStream(nil)
	_ grpcMessageStream = grpc.ServerStream(nil)
)
