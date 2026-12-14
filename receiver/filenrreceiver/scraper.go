package filenrreceiver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

const (
	scopeName   = "github.com/stackvista/sts-opentelemetry-collector/receiver/filenrreceiver"
	hostProcEnv = "HOST_PROC"

	metricAllocated       = "system.fs.file_handles.allocated"
	metricAllocatedUnused = "system.fs.file_handles.allocated_unused"
	metricInUse           = "system.fs.file_handles.in_use"
	metricUsed            = "system.fs.file_handles.used"
	metricMax             = "system.fs.file_handles.max"
)

type fileNrScraper struct {
	path string
	now  func() time.Time
}

func newFileNrScraper(cfg *Config) *fileNrScraper {
	return &fileNrScraper{path: fileNrPath(cfg.RootPath), now: time.Now}
}

// fileNrPath resolves /proc as hostmetrics does through gopsutil.
func fileNrPath(rootPath string) string {
	proc := os.Getenv(hostProcEnv)
	if proc == "" {
		proc = "/proc"
		if rootPath != "" {
			proc = filepath.Join(rootPath, proc)
		}
	}
	return filepath.Join(proc, "sys", "fs", "file-nr")
}

func (s *fileNrScraper) scrape(context.Context) (pmetric.Metrics, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		return pmetric.NewMetrics(), err
	}
	values, err := parseFileNr(string(data))
	if err != nil {
		return pmetric.NewMetrics(), fmt.Errorf("%s: %w", s.path, err)
	}
	return fileHandleMetrics(values, s.now()), nil
}

type fileNr struct {
	allocated, allocatedUnused, maximum float64
}

// parseFileNr parses file-nr as Agent V2's file_handle check does: exactly
// three tab-separated fields after trailing newlines are removed.
func parseFileNr(content string) (fileNr, error) {
	fields := strings.Split(strings.TrimRight(content, "\n"), "\t")
	if len(fields) != 3 {
		return fileNr{}, fmt.Errorf("expected 3 fields in file-nr, got %d", len(fields))
	}
	var parsed [3]float64
	for i, field := range fields {
		v, err := strconv.ParseFloat(field, 64)
		if err != nil {
			return fileNr{}, fmt.Errorf("cannot parse file-nr field %d: %w", i+1, err)
		}
		parsed[i] = v
	}
	return fileNr{allocated: parsed[0], allocatedUnused: parsed[1], maximum: parsed[2]}, nil
}

func fileHandleMetrics(v fileNr, now time.Time) pmetric.Metrics {
	md := pmetric.NewMetrics()
	sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	sm.Scope().SetName(scopeName)
	ts := pcommon.NewTimestampFromTime(now)
	used := v.allocated - v.allocatedUnused
	for _, g := range []struct {
		name  string
		value float64
	}{
		{metricAllocated, v.allocated},
		{metricAllocatedUnused, v.allocatedUnused},
		{metricInUse, used / v.maximum},
		{metricUsed, used},
		{metricMax, v.maximum},
	} {
		m := sm.Metrics().AppendEmpty()
		m.SetName(g.name)
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetTimestamp(ts)
		dp.SetDoubleValue(g.value)
	}
	return md
}
