package main

import (
	"log/slog"
	"os"
	"sync/atomic"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp/models"
)

// typedConsumer demonstrates the zero-allocation TypedConsumer fast path.
// Return true to acknowledge synchronously with zero allocations, or return
// false after capturing ev.AckToken() to acknowledge asynchronously via
// EventAcknowledger.Ack once downstream flushing completes.
type typedConsumer struct {
	log       *slog.Logger
	ack       models.EventAcknowledger
	mutations atomic.Uint64
	deletions atomic.Uint64
	expired   atomic.Uint64
}

func (c *typedConsumer) SetAcknowledger(ack models.EventAcknowledger) {
	c.ack = ack
}

func (c *typedConsumer) OnMutation(ev *models.MutationEvent) bool {
	n := c.mutations.Add(1)
	if ev.HasXattrs() {
		ev.ForEachXattr(func(key, val []byte) bool {
			c.log.Debug("mutation xattr", "key", string(ev.Key), "xattrKey", string(key), "xattrLen", len(val))
			return true
		})
	}
	if n%1000 == 1 {
		c.log.Info(
			"document mutated",
			"vbID", ev.VbID,
			"seqNo", ev.SeqNo,
			"key", string(ev.Key),
			"valueLen", len(ev.Value),
			"created", ev.IsCreated(),
		)
	}
	// Synchronous zero-alloc ack. To ack asynchronously instead, capture:
	//   tok := ev.AckToken()
	//   enqueue(tok)
	//   return false
	// and call c.ack.Ack(&tok) once processed.
	return true
}

func (c *typedConsumer) OnDeletion(ev *models.DeletionEvent) bool {
	c.deletions.Add(1)
	c.log.Info("document deleted", "vbID", ev.VbID, "seqNo", ev.SeqNo, "key", string(ev.Key))
	return true
}

func (c *typedConsumer) OnExpiration(ev *models.ExpirationEvent) bool {
	c.expired.Add(1)
	c.log.Info("document expired", "vbID", ev.VbID, "seqNo", ev.SeqNo, "key", string(ev.Key))
	return true
}

func main() {
	slogger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	consumer := &typedConsumer{log: slogger}

	connector, err := dcp.NewTypedDcpWithLogger("config.yml", consumer, slogger)
	if err != nil {
		panic(err)
	}

	defer connector.Close()

	connector.Start()
}
