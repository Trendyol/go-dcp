package servicediscovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"strconv"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
)

const (
	defaultRPCDialTimeout = 5 * time.Second
	defaultRPCCallTimeout = 5 * time.Second
)

var errRPCTimeout = errors.New("rpc call timed out")

type Client interface {
	Close() error
	Ping() error
	Register() error
	IsConnected() bool
	Reconnect() error
	Rebalance(memberNumber int, totalMembers int) error
}

type client struct {
	client         *rpc.Client
	myIdentity     *models.Identity
	targetIdentity *models.Identity
	port           int
	dialTimeout    time.Duration
	callTimeout    time.Duration
	dialRetryDelay time.Duration
	callRetryDelay time.Duration
	mu             sync.Mutex
	connected      bool
	closed         bool
}

func (c *client) connect() error {
	if c.targetIdentity == nil || c.targetIdentity.IP == "" {
		return errors.New("target identity IP is empty")
	}

	retryDelay := c.dialRetryDelay
	if retryDelay <= 0 {
		retryDelay = time.Second
	}
	dialTimeout := c.dialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultRPCDialTimeout
	}

	return helpers.Retry(
		func() error {
			c.mu.Lock()
			if c.closed {
				c.mu.Unlock()
				return errors.New("rpc client is closed")
			}
			c.mu.Unlock()

			connectAddress := net.JoinHostPort(c.targetIdentity.IP, strconv.Itoa(c.port))
			dialer := &net.Dialer{Timeout: dialTimeout}
			conn, err := dialer.DialContext(context.Background(), "tcp", connectAddress)
			if err != nil {
				return err
			}
			rpcClient := rpc.NewClient(conn)

			c.mu.Lock()
			if c.closed {
				c.mu.Unlock()
				_ = rpcClient.Close()
				return errors.New("rpc client is closed")
			}
			oldClient := c.client
			c.client = rpcClient
			c.connected = true
			c.mu.Unlock()

			if oldClient != nil {
				_ = oldClient.Close()
			}

			logger.Log.Debug("connected as rpc", "client", c.targetIdentity.Name)

			return nil
		},
		3,
		retryDelay,
	)
}

func (c *client) closeConn(markClosed bool) error {
	c.mu.Lock()
	if markClosed {
		c.closed = true
	}
	if !c.connected || c.client == nil {
		c.connected = false
		c.mu.Unlock()
		return nil
	}

	logger.Log.Debug("closing rpc client", "client", c.targetIdentity.Name)

	c.connected = false
	rpcClient := c.client
	c.client = nil
	c.mu.Unlock()

	return rpcClient.Close()
}

func (c *client) Close() error {
	return c.closeConn(true)
}

func (c *client) IsConnected() bool {
	c.mu.Lock()
	connected := c.connected
	c.mu.Unlock()
	return connected
}

func (c *client) Reconnect() error {
	logger.Log.Debug("reconnecting rpc client", "client", c.targetIdentity.Name)
	c.mu.Lock()
	c.closed = false
	c.mu.Unlock()
	return c.connect()
}

func (c *client) callOnce(serviceMethod string, args any, replyFactory func() any, timeout time.Duration) error {
	c.mu.Lock()
	rpcClient := c.client
	c.mu.Unlock()
	if rpcClient == nil {
		return errors.New("rpc client is not connected")
	}

	reply := replyFactory()
	call := rpcClient.Go(serviceMethod, args, reply, make(chan *rpc.Call, 1))
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case done := <-call.Done:
		return done.Error
	case <-timer.C:
		_ = c.closeConn(false)
		return fmt.Errorf("%w: %s after %s", errRPCTimeout, serviceMethod, timeout)
	}
}

func (c *client) call(serviceMethod string, args any, replyFactory func() any) error {
	retryDelay := c.callRetryDelay
	if retryDelay <= 0 {
		retryDelay = 100 * time.Millisecond
	}
	callTimeout := c.callTimeout
	if callTimeout <= 0 {
		callTimeout = defaultRPCCallTimeout
	}

	var lastErr error
	for attempt := range 3 {
		if attempt > 0 {
			time.Sleep(retryDelay)
		}
		err := c.callOnce(serviceMethod, args, replyFactory, callTimeout)
		if err == nil {
			return nil
		}
		lastErr = err
		// Do not retry against a closed/timed-out connection and overwrite the timeout error.
		if errors.Is(err, errRPCTimeout) {
			return err
		}
	}
	return lastErr
}

func (c *client) Ping() error {
	return c.call("Handler.Ping", Ping{From: c.myIdentity}, func() any { return new(Pong) })
}

func (c *client) Register() error {
	return c.call("Handler.Register", Register{From: c.myIdentity, Identity: c.myIdentity}, func() any { return new(bool) })
}

func (c *client) Rebalance(memberNumber int, totalMembers int) error {
	return c.call(
		"Handler.Rebalance",
		Rebalance{From: c.myIdentity, MemberNumber: memberNumber, TotalMembers: totalMembers},
		func() any { return new(bool) },
	)
}

func NewClient(port int, myIdentity *models.Identity, targetIdentity *models.Identity) (Client, error) {
	c := &client{
		port:           port,
		myIdentity:     myIdentity,
		targetIdentity: targetIdentity,
		dialTimeout:    defaultRPCDialTimeout,
		callTimeout:    defaultRPCCallTimeout,
		dialRetryDelay: time.Second,
		callRetryDelay: 100 * time.Millisecond,
	}

	err := c.connect()
	if err != nil {
		return nil, err
	}

	return c, nil
}
