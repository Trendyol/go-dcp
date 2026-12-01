package main

import (
	"sync"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/prometheus/client_golang/prometheus"
)

func newListener(name string, processed prometheus.Counter) models.Listener {
	return func(ctx *models.ListenerContext) {
		switch event := ctx.Event.(type) {
		case models.DcpMutation:
			processed.Inc()
			logger.Log.Info(
				"document mutated",
				"instance", name,
				"vbID", event.VbID,
				"eventTime", event.EventTime.UnixMilli(),
				"id", string(event.Key),
				"valueLength", len(event.Value),
				"created", event.IsCreated(),
			)
		case models.DcpDeletion:
			processed.Inc()
			logger.Log.Info(
				"document deleted",
				"instance", name,
				"vbID", event.VbID,
				"eventTime", event.EventTime.UnixMilli(),
				"id", string(event.Key),
			)
		case models.DcpExpiration:
			processed.Inc()
			logger.Log.Info(
				"document expired",
				"instance", name,
				"vbID", event.VbID,
				"eventTime", event.EventTime.UnixMilli(),
				"id", string(event.Key),
			)
		}

		ctx.Ack()
	}
}

func openConnector(name, configPath string) dcp.Dcp {
	processed := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "example_processed_events_total",
		Help: "Total DCP events processed by the example listener",
	})

	connector, err := dcp.NewDcp(configPath, newListener(name, processed))
	if err != nil {
		panic(err)
	}

	// Custom collectors registered on each instance automatically receive that
	// instance's bucket, group, and metric.labels on the shared /metrics endpoint.
	connector.SetMetricCollectors(processed)
	return connector
}

// This example opens two go-dcp instances concurrently in the same process.
// Both share :8080/metrics, with all cbgo_* and custom metrics separated by
// bucket, group, and metric.labels:
//
//	curl http://localhost:8080/metrics
//	curl http://localhost:8080/status
//	curl 'http://localhost:8080/status?group=orders-group'
func main() {
	connectors := []dcp.Dcp{
		openConnector("orders", "config_orders.yml"),
		openConnector("users", "config_users.yml"),
	}

	var wg sync.WaitGroup
	for _, connector := range connectors {
		wg.Add(1)
		go func(c dcp.Dcp) {
			defer wg.Done()
			defer c.Close()
			c.Start()
		}(connector)
	}

	wg.Wait()
}
