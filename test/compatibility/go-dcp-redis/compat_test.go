package compat

import (
	"bytes"
	"testing"

	dcpredis "github.com/Trendyol/go-dcp-redis"
	redisConfig "github.com/Trendyol/go-dcp-redis/config"
	redisCouchbase "github.com/Trendyol/go-dcp-redis/couchbase"
	_ "github.com/Trendyol/go-dcp-redis/metric"
	"github.com/Trendyol/go-dcp-redis/redis"
	_ "github.com/Trendyol/go-dcp-redis/redis/bulk"
	_ "github.com/Trendyol/go-dcp-redis/redis/client"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/rs/zerolog"
)

// Compile-time checks that go-dcp-redis types remain compatible with latest go-dcp.
var (
	_ models.EventHandler                        = (*dcpredis.DcpEventHandler)(nil)
	_ models.SystemEventHandler                  = (*models.EmptySystemEventHandler)(nil)
	_ func(redisCouchbase.Context) []redis.Model = dcpredis.DefaultMapper
)

func TestGoDcpRedisCompileAndBuilderCompatibility(t *testing.T) {
	cfg := &redisConfig.Connector{
		Dcp: dcpConfig.Dcp{
			BucketName: "test-bucket",
			Hosts:      []string{"localhost:8091"},
			Dcp: dcpConfig.ExternalDcp{
				Config: dcpConfig.ExternalDcpConfig{
					IncludeXattrs:      true,
					DisableCompression: false,
				},
			},
		},
	}

	// Verify models.DcpMutation / DcpDeletion Xattrs extensions remain source-compatible.
	mut := models.DcpMutation{Xattrs: map[string][]byte{"meta": []byte(`{"ok":true}`)}}
	del := models.DcpDeletion{Xattrs: map[string][]byte{"_app": []byte(`{"tombstone":true}`)}}
	if !mut.HasXattrs() || !del.HasXattrs() {
		t.Fatal("expected HasXattrs() to be true")
	}

	var buf bytes.Buffer
	builder := dcpredis.NewConnectorBuilder(cfg).
		SetLogger(zerolog.New(&buf)).
		SetMapper(dcpredis.DefaultMapper)

	// Passing an invalid config type exercises Build() error path without network I/O.
	if _, err := dcpredis.NewConnectorBuilder(12345).Build(); err == nil {
		t.Fatal("expected error for invalid connector config")
	}

	_ = builder
}
