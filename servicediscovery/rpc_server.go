package servicediscovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
)

const maxRPCConnections = 1024

type Server interface {
	Listen()
	Shutdown()
}

type server struct {
	listener net.Listener
	handler  *Handler
	conns    map[net.Conn]struct{}
	port     int
	mu       sync.Mutex
	wg       sync.WaitGroup
	stopping atomic.Bool
}

type Handler struct {
	serviceDiscovery ServiceDiscovery
	myIdentity       *models.Identity
	port             int
}

func (rh *Handler) Ping(_ Ping, reply *Pong) error {
	*reply = Pong{
		From: rh.myIdentity,
	}

	return nil
}

func isValidRegisterIdentity(myIdentity, target *models.Identity) error {
	if target == nil || target.IP == "" || target.Name == "" {
		return errors.New("invalid register payload: identity IP and Name are required")
	}

	ip := net.ParseIP(target.IP)
	if ip == nil {
		return fmt.Errorf("invalid register payload: malformed IP %q", target.IP)
	}

	if myIdentity != nil && myIdentity.Equal(target) {
		return errors.New("invalid register payload: cannot register self as follower")
	}

	// Block loopback registration in production pod networks where self IP is non-loopback.
	if myIdentity != nil && myIdentity.IP != "" {
		myIP := net.ParseIP(myIdentity.IP)
		if myIP != nil && !myIP.IsLoopback() && ip.IsLoopback() {
			return fmt.Errorf("invalid register payload: loopback IP %q rejected", target.IP)
		}
	}

	return nil
}

func (rh *Handler) Register(payload Register, reply *bool) error {
	if err := isValidRegisterIdentity(rh.myIdentity, payload.Identity); err != nil {
		*reply = false
		return err
	}

	followerClient, err := NewClient(rh.port, rh.myIdentity, payload.Identity)
	if err != nil {
		*reply = false
		return err
	}

	followerService := NewService(followerClient, payload.Identity.Name, payload.Identity.ClusterJoinTime)
	rh.serviceDiscovery.Add(followerService)

	logger.Log.Debug("registered client", "client", payload.Identity.Name)

	*reply = true

	return nil
}

func (rh *Handler) Rebalance(payload Rebalance, reply *bool) error {
	if payload.TotalMembers < 1 || payload.TotalMembers > config.MaxTotalMembers ||
		payload.MemberNumber < 1 || payload.MemberNumber > payload.TotalMembers {
		*reply = false
		return fmt.Errorf("invalid rebalance payload: memberNumber=%d totalMembers=%d", payload.MemberNumber, payload.TotalMembers)
	}

	rh.serviceDiscovery.SetInfo(payload.MemberNumber, payload.TotalMembers)

	*reply = true

	return nil
}

func (s *server) trackConn(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping.Load() || len(s.conns) >= maxRPCConnections {
		return false
	}
	if s.conns == nil {
		s.conns = make(map[net.Conn]struct{})
	}
	s.conns[conn] = struct{}{}
	return true
}

func (s *server) untrackConn(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
}

func (s *server) Listen() {
	rpcServer := rpc.NewServer()

	err := rpcServer.Register(s.handler)
	if err != nil {
		logger.Log.Error("error while registering rpc handler", "error", err)
		panic(err)
	}

	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		logger.Log.Error("error while listening rpc server", "error", err)
		panic(err)
	}

	s.mu.Lock()
	if s.stopping.Load() {
		s.mu.Unlock()
		_ = listener.Close()
		return
	}
	s.listener = listener
	s.wg.Add(1)
	s.mu.Unlock()

	logger.Log.Info("rpc server started", "port", s.port)

	go func() {
		defer s.wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				if s.stopping.Load() || errors.Is(err, net.ErrClosed) {
					break
				}
				logger.Log.Error("rpc server accept error", "error", err)
				time.Sleep(50 * time.Millisecond)
				continue
			}

			if !s.trackConn(conn) {
				_ = conn.Close()
				continue
			}

			s.wg.Add(1)
			go func(c net.Conn) {
				defer s.wg.Done()
				defer s.untrackConn(c)
				rpcServer.ServeConn(c)
			}(conn)
		}

		logger.Log.Info("rpc server stopped")
	}()
}

func (s *server) Shutdown() {
	s.mu.Lock()
	s.stopping.Store(true)
	listener := s.listener
	s.listener = nil
	activeConns := make([]net.Conn, 0, len(s.conns))
	for conn := range s.conns {
		activeConns = append(activeConns, conn)
	}
	s.mu.Unlock()

	if listener != nil {
		if err := listener.Close(); err != nil {
			logger.Log.Error("error while closing rpc server", "error", err)
		}
	}

	for _, conn := range activeConns {
		_ = conn.Close()
	}

	s.wg.Wait()
}

func NewServer(port int, myIdentity *models.Identity, serviceDiscovery ServiceDiscovery) Server {
	return &server{
		port:  port,
		conns: make(map[net.Conn]struct{}),
		handler: &Handler{
			port:             port,
			myIdentity:       myIdentity,
			serviceDiscovery: serviceDiscovery,
		},
	}
}
