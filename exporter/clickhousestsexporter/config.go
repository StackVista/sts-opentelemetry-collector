// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//nolint:lll
package clickhousestsexporter // import "github.com/stackvista/sts-opentelemetry-collector/exporter/clickhousestsexporter"

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

// Config defines configuration for Elastic exporter.
type Config struct {
	TimeoutSettings           exporterhelper.TimeoutConfig `mapstructure:",squash"`
	configretry.BackOffConfig `mapstructure:"retry_on_failure"`
	QueueSettings             exporterhelper.QueueBatchConfig `mapstructure:"sending_queue"`

	// Endpoint is the clickhouse endpoint.
	Endpoint string `mapstructure:"endpoint"`
	// ShardCluster enables native-protocol writes to replicas discovered in system.clusters.
	ShardCluster         string        `mapstructure:"shard_cluster"`
	ShardRefreshInterval time.Duration `mapstructure:"shard_refresh_interval"`
	// Username is the authentication username.
	Username string `mapstructure:"username"`
	// Username is the authentication password.
	Password configopaque.String `mapstructure:"password"`
	// Database is the database name to export.
	Database string `mapstructure:"database"`
	// ResourceDatabase targets the replicated typed log and span resource tables.
	ResourceDatabase string `mapstructure:"resource_database"`
	// ConnectionParams is the extra connection parameters with map format. for example compression/dial_timeout
	ConnectionParams map[string]string `mapstructure:"connection_params"`
	// LogsTableName is the table name for logs. default is `otel_logs_v1`.
	LogsTableName string `mapstructure:"logs_table_name"`
	// TracesTableName is the table name for logs. default is `otel_traces`.
	TracesTableName string `mapstructure:"traces_table_name"`
	// TraceStorageFormat selects a single trace writer: legacy or typed_v1.
	TraceStorageFormat string `mapstructure:"trace_storage_format"`
	// MetricsTableName is the table name for metrics. default is `otel_metrics`.
	MetricsTableName string `mapstructure:"metrics_table_name"`
	// ResourcesTableName is the table name for resources. default is `otel_resources`.
	ResourcesTableName string `mapstructure:"resources_table_name"`
	// LogsResourcesTableName is the table name for resources of logs. default is `otel_logs_resources_v1`.
	LogsResourcesTableName string `mapstructure:"logs_resources_table_name"`

	// Deprecated: Use 'ttl' instead
	TTLDays uint `mapstructure:"ttl_days"`
	// TTL is The data time-to-live example 30m, 48h. 0 means no ttl.
	TTL time.Duration `mapstructure:"ttl"`
	// Create the traces table on startup
	CreateTracesTable bool `mapstructure:"create_traces_table"`
	// Create the resources table on startup
	CreateResourcesTable bool `mapstructure:"create_resources_table"`
	// Deprecated: log tables are managed by StackState; this must remain false.
	CreateLogsTable bool `mapstructure:"create_logs_table"`

	driverName string
}

const defaultDatabase = "default"

const (
	TraceStorageFormatLegacy  = "legacy"
	TraceStorageFormatTypedV1 = "typed_v1"
)

const (
	localLogsTable          = "otel_logs_v1"
	globalLogResourcesTable = "otel_logs_resources_v1"
)

var databaseIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (cfg *Config) resourceTable(table string) string {
	if cfg.ResourceDatabase == "" {
		return table
	}
	return "`" + cfg.ResourceDatabase + "`." + table
}

func (cfg *Config) validateLogTarget(option, target, expected string) error {
	// The managed schema attaches its materialized views to these exact tables.
	managed := cfg.ResourceDatabase != "" || cfg.ShardCluster != "" || cfg.TraceStorageFormat == TraceStorageFormatTypedV1 || cfg.Database == "otel_v1"
	database, name, qualified := strings.Cut(target, ".")
	if !qualified {
		name = target
	}
	name = strings.Trim(strings.TrimSpace(name), "`\"")
	if managed {
		expectedDatabase := cfg.Database
		if expected == globalLogResourcesTable && cfg.ResourceDatabase != "" {
			expectedDatabase = cfg.ResourceDatabase
		}
		if qualified && strings.Trim(strings.TrimSpace(database), "`\"") != expectedDatabase {
			return fmt.Errorf("%s must use the configured v1 database %q", option, expectedDatabase)
		}
		if name != expected {
			return fmt.Errorf("%s must target the v1 table %s", option, expected)
		}
		return nil
	}
	if strings.HasSuffix(name, "_distributed") {
		return fmt.Errorf("%s targets a Distributed read table; use %s", option, expected)
	}
	return nil
}

func (cfg *Config) validateTraceStorageFormat() error {
	switch cfg.TraceStorageFormat {
	case "", TraceStorageFormatLegacy:
		return nil
	case TraceStorageFormatTypedV1:
		if cfg.CreateTracesTable || cfg.CreateResourcesTable {
			return errors.New("typed trace tables are managed by StackState; create_traces_table and create_resources_table must be false")
		}
		return nil
	default:
		return fmt.Errorf("unknown trace_storage_format %q: use legacy or typed_v1", cfg.TraceStorageFormat)
	}
}

var (
	ErrConfigNoEndpoint      = errors.New("endpoint must be specified")
	ErrConfigInvalidEndpoint = errors.New("endpoint must be url format")
	//nolint:lll
	ErrConfigTTL = errors.New("both 'ttl_days' and 'ttl' can not be provided. 'ttl_days' is deprecated, use 'ttl' instead")
)

// Validate the clickhouse server configuration.
func (cfg *Config) Validate() error {
	err := cfg.validateTraceStorageFormat()
	if cfg.ResourceDatabase != "" && !databaseIdentifier.MatchString(cfg.ResourceDatabase) {
		err = errors.Join(err, errors.New("resource_database must be a ClickHouse identifier"))
	}
	if cfg.Endpoint == "" {
		err = errors.Join(err, ErrConfigNoEndpoint)
	}
	dsn, e := cfg.BuildDSN(cfg.Database)
	if e != nil {
		err = errors.Join(err, e)
	}

	if cfg.TTL > 0 && cfg.TTLDays > 0 {
		err = errors.Join(err, ErrConfigTTL)
	}

	// Validate DSN with clickhouse driver.
	// Last chance to catch invalid config.
	if opts, e := clickhouse.ParseDSN(dsn); e != nil {
		err = errors.Join(err, e)
	} else if cfg.ShardCluster != "" && opts.Protocol != clickhouse.Native {
		err = errors.Join(err, errors.New("shard_cluster requires a native ClickHouse endpoint"))
	}

	if cfg.ShardRefreshInterval < 0 {
		err = errors.Join(err, errors.New("shard_refresh_interval must be nonnegative"))
	}
	return err
}

func (cfg *Config) BuildDSN(database string) (string, error) {
	dsnURL, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return "", fmt.Errorf("%w: %s", ErrConfigInvalidEndpoint, err.Error())
	}

	queryParams := dsnURL.Query()

	// Add connection params to query params.
	for k, v := range cfg.ConnectionParams {
		queryParams.Set(k, v)
	}

	// Enable TLS if scheme is https. This flag is necessary to support https connections.
	if dsnURL.Scheme == "https" {
		queryParams.Set("secure", "true")
	}

	// Override database if specified in config.
	if cfg.Database != "" {
		dsnURL.Path = cfg.Database
	}

	// Override database if specified in database param.
	if database != "" {
		dsnURL.Path = database
	}

	// Use default database if not specified in any other place.
	if database == "" && cfg.Database == "" && dsnURL.Path == "" {
		dsnURL.Path = defaultDatabase
	}

	// Override username and password if specified in config.
	if cfg.Username != "" {
		dsnURL.User = url.UserPassword(cfg.Username, string(cfg.Password))
	}

	dsnURL.RawQuery = queryParams.Encode()

	return dsnURL.String(), nil
}

func (cfg *Config) BuildDB(database string) (*sql.DB, error) {
	dsn, err := cfg.BuildDSN(database)
	if err != nil {
		return nil, err
	}

	// Safeguard against zero-values
	if cfg.driverName == "" {
		cfg.driverName = "clickhouse"
	}

	// ClickHouse sql driver will read clickhouse settings from the DSN string.
	// It also ensures defaults.
	// See https://github.com/ClickHouse/clickhouse-go/blob/08b27884b899f587eb5c509769cd2bdf74a9e2a1/clickhouse_std.go#L189
	conn, err := sql.Open(cfg.driverName, dsn)
	if err != nil {
		return nil, err
	}

	return conn, nil

}

// utility testing function
func (cfg *Config) SetDriverName(driverName string) {
	cfg.driverName = driverName
}
