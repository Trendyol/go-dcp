package servicediscovery

import (
	"fmt"
	"net"
	"net/rpc"
	"sync"

	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
)

type Server interface {
	Listen()
	Shutdown()
}

type server struct {
	listener net.Listener
	handler  *Handler
	port     int
	mu       sync.Mutex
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

func (rh *Handler) Register(payload Register, reply *bool) error {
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
	rh.serviceDiscovery.SetInfo(payload.MemberNumber, payload.TotalMembers)

	*reply = true

	return nil
}

func (s *server) Listen() {
	server := rpc.NewServer()

	err := server.Register(s.handler)
	if err != nil {
		logger.Log.Error("error while registering rpc handler", "error", err)
		panic(err)
	}

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		logger.Log.Error("error while listening rpc server", "error", err)
		panic(err)
	}

	s.mu.Lock()
	s.listener = listener
	s.mu.Unlock()
	logger.Log.Info("rpc server started", "port", s.port)

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				logger.Log.Error("rpc server error", "error", err)

				break
			}

			go server.ServeConn(conn)
		}

		logger.Log.Info("rpc server stopped")
	}()
}

func (s *server) Shutdown() {
	s.mu.Lock()
	listener := s.listener
	s.listener = nil
	s.mu.Unlock()

	if listener == nil {
		return
	}

	err := listener.Close()
	if err != nil {
		logger.Log.Error("error while closing rpc server", "error", err)
	}
}

func NewServer(port int, myIdentity *models.Identity, serviceDiscovery ServiceDiscovery) Server {
	return &server{
		port: port,
		handler: &Handler{
			port:             port,
			myIdentity:       myIdentity,
			serviceDiscovery: serviceDiscovery,
		},
	}
}
