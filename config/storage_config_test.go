package config

import (
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestStorageConfigDefaultsAndValidation(t *testing.T) {
	base := func() *Dcp {
		return &Dcp{
			Hosts:      []string{"localhost:8091"},
			Username:   "user",
			Password:   "pass",
			BucketName: "src",
			Metadata:   Metadata{Type: MetadataTypeNoop},
			Dcp: ExternalDcp{
				Group: DCPGroup{
					Name:       "grp",
					Membership: DCPGroupMembership{Type: "static"},
				},
			},
		}
	}

	c := base()
	if err := c.ApplyDefaultsWithoutLoggingErr(); err != nil {
		t.Fatalf("ApplyDefaults failed: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	if c.Storage.Target != StorageTargetAuto ||
		c.Storage.DefaultWatchInterval != DefaultStorageWatchInterval ||
		c.Storage.MaxValueSizeBytes != DefaultStorageMaxValueSizeBytes ||
		c.Storage.MaxWatchers != DefaultStorageMaxWatchers {
		t.Fatalf("unexpected storage defaults: %+v", c.Storage)
	}

	// Direct Validate() without ApplyDefaults must also succeed on zero Storage.
	raw := base()
	raw.Dcp.Group.Membership.MemberNumber = 1
	raw.Dcp.Group.Membership.TotalMembers = 1
	if err := raw.Validate(); err != nil {
		t.Fatalf("direct Validate() without ApplyDefaults failed: %v", err)
	}

	// Clone preserves Storage cleanly.
	c.Storage.ReadOnly = true
	cp := c.Clone()
	if cp.Storage != c.Storage {
		t.Fatalf("Clone did not preserve Storage: got %+v want %+v", cp.Storage, c.Storage)
	}

	// LogValue includes storage fields cleanly without panicking.
	logStr := c.LogValue().String()
	if !strings.Contains(logStr, "storageTarget=auto") || !strings.Contains(logStr, "storageDisabled=false") {
		t.Fatalf("LogValue missing expected storage fields: %s", logStr)
	}

	// YAML unmarshaling of all storage.* fields.
	yamlCfg := `
hosts: ["localhost:8091"]
username: "u"
password: "p"
bucketName: "src"
metadata:
  type: "noop"
dcp:
  group:
    name: "grp"
    membership:
      type: "static"
storage:
  disabled: false
  readOnly: true
  target: "source"
  scope: "custom_s"
  collection: "custom_c"
  defaultWatchInterval: "2s"
  maxValueSizeBytes: 16384
  maxWatchers: 12
`
	var parsed Dcp
	if err := yaml.Unmarshal([]byte(yamlCfg), &parsed); err != nil {
		t.Fatalf("yaml.Unmarshal failed: %v", err)
	}
	if err := parsed.ApplyDefaultsWithoutLoggingErr(); err != nil {
		t.Fatalf("parsed ApplyDefaults failed: %v", err)
	}
	if err := parsed.Validate(); err != nil {
		t.Fatalf("parsed Validate failed: %v", err)
	}
	if !parsed.Storage.ReadOnly || parsed.Storage.Target != StorageTargetSource ||
		parsed.Storage.Scope != "custom_s" || parsed.Storage.Collection != "custom_c" ||
		parsed.Storage.DefaultWatchInterval != 2*time.Second ||
		parsed.Storage.MaxValueSizeBytes != 16384 || parsed.Storage.MaxWatchers != 12 {
		t.Fatalf("unexpected YAML-parsed storage config: %+v", parsed.Storage)
	}

	badCases := []func(*Dcp){
		func(c *Dcp) { c.Storage.Target = "invalid" },
		func(c *Dcp) { c.Storage.Target = StorageTargetMetadata },
		func(c *Dcp) { c.Storage.DefaultWatchInterval = -time.Second },
		func(c *Dcp) { c.Storage.MaxValueSizeBytes = -1 },
		func(c *Dcp) { c.Storage.MaxValueSizeBytes = MaxStorageValueSizeBytes + 1 },
		func(c *Dcp) { c.Storage.MaxWatchers = -1 },
		func(c *Dcp) { c.Storage.MaxWatchers = MaxStorageWatchersLimit + 1 },
		func(c *Dcp) { c.Storage.Scope = " leading" },
		func(c *Dcp) { c.Storage.Scope = "bad scope" },
		func(c *Dcp) { c.Storage.Scope = "*" },
		func(c *Dcp) { c.Storage.Scope = "\xff" },
		func(c *Dcp) { c.Storage.Collection = "bad\tcoll" },
		func(c *Dcp) { c.Storage.Collection = "*" },
		// Non-default scope without collection rejected under source, auto, AND metadata.
		func(c *Dcp) {
			c.Storage.Target = StorageTargetSource
			c.Storage.Scope = "custom_scope"
			c.Storage.Collection = ""
		},
		func(c *Dcp) {
			c.Storage.Target = StorageTargetAuto
			c.Storage.Scope = "custom_scope"
			c.Storage.Collection = ""
		},
		func(c *Dcp) {
			c.Storage.Target = StorageTargetSource
			c.Storage.Scope = "custom_scope"
			c.Storage.Collection = DefaultCollectionName
		},
		func(c *Dcp) {
			c.Metadata = Metadata{
				Type:   MetadataTypeCouchbase,
				Config: map[string]string{"bucket": "meta-bkt", "scope": "meta_s", "collection": "meta_c"},
			}
			c.Storage.Target = StorageTargetMetadata
			c.Storage.Scope = "other_scope"
			c.Storage.Collection = ""
		},
		func(c *Dcp) {
			c.Metadata = Metadata{
				Type:   MetadataTypeCouchbase,
				Config: map[string]string{"bucket": "meta-bkt", "scope": "meta_s", "collection": "meta_c"},
			}
			c.Storage.Target = StorageTargetMetadata
			c.Storage.Collection = DefaultCollectionName
		},
	}
	for i, mutate := range badCases {
		cfg := base()
		mutate(cfg)
		if err := cfg.ApplyDefaultsWithoutLoggingErr(); err != nil {
			t.Fatalf("case %d ApplyDefaults failed: %v", i, err)
		}
		if err := cfg.Validate(); err == nil {
			t.Errorf("case %d expected validation error, got nil", i)
		}
	}

	// Disabled storage skips metadata target and scope/collection dependency checks.
	disabledMeta := base()
	disabledMeta.Storage.Disabled = true
	disabledMeta.Storage.Target = StorageTargetMetadata
	disabledMeta.Storage.Scope = "custom_scope"
	if err := disabledMeta.ApplyDefaultsWithoutLoggingErr(); err != nil {
		t.Fatalf("ApplyDefaults failed: %v", err)
	}
	if err := disabledMeta.Validate(); err != nil {
		t.Fatalf("Validate failed for disabled storage: %v", err)
	}

	// Explicit storage.target=metadata succeeds when couchbase metadata has custom scope + collection.
	cbMeta := base()
	cbMeta.Metadata = Metadata{
		Type:   MetadataTypeCouchbase,
		Config: map[string]string{"bucket": "meta-bucket", "scope": "meta_s", "collection": "meta_c"},
	}
	cbMeta.Storage.Target = StorageTargetMetadata
	if err := cbMeta.ApplyDefaultsWithoutLoggingErr(); err != nil {
		t.Fatalf("ApplyDefaults failed: %v", err)
	}
	if err := cbMeta.Validate(); err != nil {
		t.Fatalf("Validate failed for metadata target: %v", err)
	}

	// ParseCouchbaseMetadata handles nil receiver and malformed metadata.config without panicking.
	var nilCfg *Dcp
	if _, err := nilCfg.ParseCouchbaseMetadata(); err == nil {
		t.Fatal("expected error for nil ParseCouchbaseMetadata")
	}
	badMeta := base()
	badMeta.Metadata = Metadata{
		Type:   MetadataTypeCouchbase,
		Config: map[string]string{"bucket": "meta-bucket", "maxQueueSize": "not-an-int"},
	}
	if _, err := badMeta.ParseCouchbaseMetadata(); err == nil {
		t.Fatal("expected error from ParseCouchbaseMetadata on invalid maxQueueSize")
	}
}
