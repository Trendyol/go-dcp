package servicediscovery

import (
	"errors"
	"fmt"
	"net/rpc"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
)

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
	dialRetryDelay time.Duration
	callRetryDelay time.Duration
	mu             sync.Mutex
	connected      bool
}

func (c *client) connect() error {
	retryDelay := c.dialRetryDelay
	if retryDelay == 0 {
		retryDelay = time.Second
	}

	return helpers.Retry(
		func() error {
			connectAddress := fmt.Sprintf("%s:%d", c.targetIdentity.IP, c.port)
			rpcClient, err := rpc.Dial("tcp", connectAddress)
			if err != nil {
				return err
			}

			c.mu.Lock()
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

func (c *client) Close() error {
	c.mu.Lock()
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

func (c *client) IsConnected() bool {
	c.mu.Lock()
	connected := c.connected
	c.mu.Unlock()
	return connected
}

func (c *client) Reconnect() error {
	logger.Log.Debug("reconnecting rpc client", "client", c.targetIdentity.Name)
	return c.connect()
}

func (c *client) call(serviceMethod string, args any, reply any) error {
	retryDelay := c.callRetryDelay
	if retryDelay == 0 {
		retryDelay = 100 * time.Millisecond
	}

	return helpers.Retry(
		func() error {
			c.mu.Lock()
			rpcClient := c.client
			c.mu.Unlock()
			if rpcClient == nil {
				return errors.New("rpc client is not connected")
			}

			return rpcClient.Call(serviceMethod, args, reply)
		},
		3,
		retryDelay,
	)
}

func (c *client) Ping() error {
	var reply Pong
	return c.call("Handler.Ping", Ping{From: c.myIdentity}, &reply)
}

func (c *client) Register() error {
	var reply bool
	return c.call("Handler.Register", Register{From: c.myIdentity, Identity: c.myIdentity}, &reply)
}

func (c *client) Rebalance(memberNumber int, totalMembers int) error {
	var reply bool
	return c.call(
		"Handler.Rebalance",
		Rebalance{From: c.myIdentity, MemberNumber: memberNumber, TotalMembers: totalMembers},
		&reply,
	)
}

func NewClient(port int, myIdentity *models.Identity, targetIdentity *models.Identity) (Client, error) {
	c := &client{
		port:           port,
		myIdentity:     myIdentity,
		targetIdentity: targetIdentity,
		dialRetryDelay: time.Second,
		callRetryDelay: 100 * time.Millisecond,
	}

	err := c.connect()
	if err != nil {
		return nil, err
	}

	return c, nil
}
