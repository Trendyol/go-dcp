package integration

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	godcp "github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func panicVersion(version string) {
	panic(fmt.Sprintf("invalid version: %v", version))
}

func parseVersion(version string) (int, int, int) {
	parse := strings.Split(version, ".")
	if len(parse) < 3 {
		panicVersion(version)
	}

	major, err := strconv.Atoi(parse[0])
	if err != nil {
		panicVersion(version)
	}

	minor, err := strconv.Atoi(parse[1])
	if err != nil {
		panicVersion(version)
	}

	patch, err := strconv.Atoi(parse[2])
	if err != nil {
		panicVersion(version)
	}

	return major, minor, patch
}

func isVersion5xx(version string) bool {
	major, _, _ := parseVersion(version)
	return major == 5
}

func getConfig() *config.Dcp {
	return &config.Dcp{
		Hosts:      []string{"localhost:8091"},
		Username:   "user",
		Password:   "123456",
		BucketName: "dcp-test",
		Dcp: config.ExternalDcp{
			Group: config.DCPGroup{
				Name: "groupName",
				Membership: config.DCPGroupMembership{
					RebalanceDelay: 3 * time.Second,
				},
			},
		},
	}
}

func setupContainer(ctx context.Context, c *config.Dcp, version string) (testcontainers.Container, error) {
	var entrypoint string
	if isVersion5xx(version) {
		entrypoint = "./../../scripts/entrypoint_5.sh"
	} else {
		entrypoint = "./../../scripts/entrypoint.sh"
	}

	req := testcontainers.ContainerRequest{
		Image:        fmt.Sprintf("couchbase/server:%v", version),
		ExposedPorts: []string{"8091/tcp", "8093/tcp", "11210/tcp"},
		HostConfigModifier: func(hc *container.HostConfig) {
			hostIP := netip.MustParseAddr("0.0.0.0")
			hc.PortBindings = network.PortMap{
				network.MustParsePort("8091/tcp"):  {{HostIP: hostIP, HostPort: "8091"}},
				network.MustParsePort("8093/tcp"):  {{HostIP: hostIP, HostPort: "8093"}},
				network.MustParsePort("11210/tcp"): {{HostIP: hostIP, HostPort: "11210"}},
			}
		},
		WaitingFor: wait.ForLog("/entrypoint.sh couchbase-server").WithStartupTimeout(2 * time.Minute),
		Env: map[string]string{
			"USERNAME":                  c.Username,
			"PASSWORD":                  c.Password,
			"BUCKET_NAME":               c.BucketName,
			"BUCKET_TYPE":               "couchbase",
			"BUCKET_RAMSIZE":            "1024",
			"CLUSTER_RAMSIZE":           "1024",
			"CLUSTER_INDEX_RAMSIZE":     "512",
			"CLUSTER_EVENTING_RAMSIZE":  "256",
			"CLUSTER_FTS_RAMSIZE":       "256",
			"CLUSTER_ANALYTICS_RAMSIZE": "1024",
			"INDEX_STORAGE_SETTING":     "memopt",
			"REST_PORT":                 "8091",
			"CAPI_PORT":                 "8092",
			"QUERY_PORT":                "8093",
			"FTS_PORT":                  "8094",
			"MEMCACHED_SSL_PORT":        "11207",
			"MEMCACHED_PORT":            "11210",
			"SSL_REST_PORT":             "18091",
		},
		Entrypoint: []string{
			"/config-entrypoint.sh",
		},
		Files: []testcontainers.ContainerFile{
			{
				HostFilePath:      entrypoint,
				ContainerFilePath: "/config-entrypoint.sh",
				FileMode:          0o755,
			},
		},
	}

	return testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
}

func insertDataToContainer(t *testing.T, c *config.Dcp, iteration int, chunkSize int, bulkSize int) error {
	t.Helper()
	logger.Log.Info("mock data stream started", "iteration", iteration)

	client := couchbase.NewClient(c)

	err := client.Connect()
	if err != nil {
		return err
	}
	defer client.Close()

	for iter := range iteration {
		for chunk := range chunkSize {
			wg := &sync.WaitGroup{}
			wg.Add(bulkSize)

			for id := range bulkSize {
				go func(id int, chunk int) {
					defer wg.Done()
					ch := make(chan error, 1)

					opm := couchbase.NewAsyncOp(context.Background())

					op, err := client.GetAgent().Set(gocbcore.SetOptions{
						Key:           []byte(fmt.Sprintf("%v_%v_%v", iter, chunk, id)),
						Value:         []byte(fmt.Sprintf("%v_%v_%v", iter, chunk, id)),
						Deadline:      time.Now().Add(time.Second * 5),
						RetryStrategy: gocbcore.NewBestEffortRetryStrategy(nil),
					}, func(_ *gocbcore.StoreResult, err error) {
						opm.Resolve()

						ch <- err
					})

					if err = opm.Wait(op, err); err != nil {
						t.Error(err)
						return
					}

					if err = <-ch; err != nil {
						t.Error(err)
					}
				}(id, chunk)
			}

			wg.Wait()
		}
	}

	logger.Log.Info("mock data stream finished", "totalSize", iteration)
	return nil
}

func test(t *testing.T, version string) {
	t.Helper()
	chunkSize := 4
	bulkSize := 1024
	iteration := 512
	mockDataSize := iteration * bulkSize * chunkSize
	totalNotify := 10
	notifySize := mockDataSize / totalNotify

	c := getConfig()
	c.ApplyDefaults()

	ctx := context.Background()

	container, err := setupContainer(ctx, c, version)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = container.Terminate(context.Background())
	})

	var counter atomic.Int32
	finish := make(chan struct{}, 1)

	dcp, err := godcp.NewDcp(c, func(ctx *models.ListenerContext) {
		if _, ok := ctx.Event.(models.DcpMutation); ok {
			ctx.Ack()

			val := int(counter.Add(1))

			if val%notifySize == 0 {
				logger.Log.Info("processed", "current", val/notifySize, "total", totalNotify)
			}

			if val == mockDataSize {
				finish <- struct{}{}
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		<-dcp.WaitUntilReady()
		if insertErr := insertDataToContainer(t, c, iteration, chunkSize, bulkSize); insertErr != nil {
			t.Errorf("insertDataToContainer failed: %v", insertErr)
			dcp.Close()
		}
	}()

	go func() {
		<-finish
		dcp.Close()
	}()

	dcp.Start()

	err = container.Terminate(ctx)
	if err != nil {
		t.Fatal(err)
	}

	logger.Log.Info("mock data stream finished", "totalSize", counter.Load())
}

func testTraces(ctx *models.ListenerContext) {
	// Traces
	lt1 := ctx.ListenerTracerComponent.InitializeListenerTrace("test1", map[string]interface{}{})
	lt11 := ctx.ListenerTracerComponent.CreateListenerTrace(lt1, "test1-1", map[string]interface{}{})
	lt11.Finish()
	lt12 := ctx.ListenerTracerComponent.CreateListenerTrace(lt1, "test1-2", map[string]interface{}{
		"test1-2": "This is a test metadata",
	})
	lt121 := ctx.ListenerTracerComponent.CreateListenerTrace(lt12, "test1-2-1", map[string]interface{}{})
	lt121.Finish()
	lt12.Finish()
	lt1.Finish()
}

func testWithTraces(t *testing.T, version string) {
	t.Helper()
	chunkSize := 4
	bulkSize := 1024
	iteration := 512
	mockDataSize := iteration * bulkSize * chunkSize
	totalNotify := 10
	notifySize := mockDataSize / totalNotify

	c := getConfig()
	c.ApplyDefaults()

	ctx := context.Background()

	container, err := setupContainer(ctx, c, version)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = container.Terminate(context.Background())
	})

	var counter atomic.Int32
	finish := make(chan struct{}, 1)

	dcp, err := godcp.NewDcp(c, func(ctx *models.ListenerContext) {
		if _, ok := ctx.Event.(models.DcpMutation); ok {
			ctx.Ack()
			testTraces(ctx)

			val := int(counter.Add(1))

			if val%notifySize == 0 {
				logger.Log.Info("processed", "current", val/notifySize, "total", totalNotify)
			}

			if val == mockDataSize {
				finish <- struct{}{}
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		<-dcp.WaitUntilReady()
		if insertErr := insertDataToContainer(t, c, iteration, chunkSize, bulkSize); insertErr != nil {
			t.Errorf("insertDataToContainer failed: %v", insertErr)
			dcp.Close()
		}
	}()

	go func() {
		<-finish
		dcp.Close()
	}()

	dcp.Start()

	err = container.Terminate(ctx)
	if err != nil {
		t.Fatal(err)
	}

	logger.Log.Info("mock data stream finished", "totalSize", counter.Load())
}

func TestDcp(t *testing.T) {
	version := os.Getenv("CB_VERSION")
	if version == "" {
		version = "8.0.3"
	}

	t.Run(version, func(t *testing.T) {
		test(t, version)
	})
}

func TestDcpWithTraces(t *testing.T) {
	t.Skip()

	version := os.Getenv("CB_VERSION")

	if version == "" {
		t.Skip("Skipping test")
	}

	t.Run(version, func(t *testing.T) {
		testWithTraces(t, version)
	})
}
