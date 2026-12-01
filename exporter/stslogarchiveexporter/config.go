package stslogarchiveexporter

import (
	"errors"
	"net/url"
	"regexp"
	"strings"

	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

type Config struct {
	exporterhelper.TimeoutConfig `mapstructure:",squash"`
	Retry                        configretry.BackOffConfig `mapstructure:"retry_on_failure"`

	Bucket                string `mapstructure:"bucket"`
	Region                string `mapstructure:"region"`
	Endpoint              string `mapstructure:"endpoint"`
	ForcePathStyle        bool   `mapstructure:"s3_force_path_style"`
	Prefix                string `mapstructure:"prefix"`
	MaxRecordsPerFile     int    `mapstructure:"max_records_per_file"`
	MaxBytesPerFile       int    `mapstructure:"max_bytes_per_file"`
	MaxConcurrentRequests int    `mapstructure:"max_concurrent_requests"`
}

var partitionName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func (c *Config) Validate() error {
	if c.Bucket == "" || c.Region == "" {
		return errors.New("bucket and region are required")
	}
	if c.Timeout <= 0 || c.MaxRecordsPerFile <= 0 || c.MaxBytesPerFile < 4096 || c.MaxConcurrentRequests <= 0 {
		return errors.New("timeout and file bounds must be positive; max_bytes_per_file must be at least 4096")
	}
	if c.Prefix == "" || strings.HasPrefix(c.Prefix, "/") || strings.HasSuffix(c.Prefix, "/") {
		return errors.New("prefix must be a nonempty relative object prefix")
	}
	for _, part := range strings.Split(c.Prefix, "/") {
		if !partitionName.MatchString(part) || part == "." || part == ".." {
			return errors.New("prefix contains an unsafe path segment")
		}
	}
	if c.Endpoint != "" {
		u, err := url.Parse(c.Endpoint)
		if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") ||
			u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("endpoint must be an http(s) URL without credentials, query or fragment")
		}
	}
	return nil
}
