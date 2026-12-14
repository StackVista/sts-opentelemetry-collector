package filenrreceiver //nolint:testpackage // Uses the unexported scraper.

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

func testNow() time.Time { return time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC) }

func writeHost(t *testing.T, content string) string {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "proc", "sys", "fs")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "file-nr"), []byte(content), 0o600))
	return root
}

func gauges(t *testing.T, md pmetric.Metrics) map[string]float64 {
	t.Helper()
	require.Equal(t, 1, md.ResourceMetrics().Len())
	rm := md.ResourceMetrics().At(0)
	assert.Zero(t, rm.Resource().Attributes().Len())
	require.Equal(t, 1, rm.ScopeMetrics().Len())
	metrics := rm.ScopeMetrics().At(0).Metrics()
	got := map[string]float64{}
	for i := range metrics.Len() {
		m := metrics.At(i)
		require.Equal(t, pmetric.MetricTypeGauge, m.Type(), m.Name())
		assert.Empty(t, m.Unit(), m.Name())
		require.Equal(t, 1, m.Gauge().DataPoints().Len(), m.Name())
		dp := m.Gauge().DataPoints().At(0)
		assert.Zero(t, dp.Attributes().Len(), m.Name())
		assert.Equal(t, pcommon.NewTimestampFromTime(testNow()), dp.Timestamp(), m.Name())
		require.Equal(t, pmetric.NumberDataPointValueTypeDouble, dp.ValueType(), m.Name())
		got[m.Name()] = dp.DoubleValue()
	}
	return got
}

// The expectations are Agent V2's TestFhCheckLinux.
func TestScrapeMatchesAgentV2(t *testing.T) {
	t.Setenv(hostProcEnv, "")
	for name, tc := range map[string]struct {
		content string
		want    map[string]float64
	}{
		"sample 1": {"896\t201\t101478\n", map[string]float64{
			metricAllocated:       896,
			metricAllocatedUnused: 201,
			metricInUse:           0.006848775103963421,
			metricUsed:            695,
			metricMax:             101478,
		}},
		"sample 2": {"800\t453\t101478\n", map[string]float64{
			metricAllocated:       800,
			metricAllocatedUnused: 453,
			metricInUse:           0.003419460375647924,
			metricUsed:            347,
			metricMax:             101478,
		}},
		"no trailing newline": {"10\t0\t40", map[string]float64{
			metricAllocated:       10,
			metricAllocatedUnused: 0,
			metricInUse:           0.25,
			metricUsed:            10,
			metricMax:             40,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newFileNrScraper(&Config{RootPath: writeHost(t, tc.content)})
			s.now = testNow
			md, err := s.scrape(context.Background())
			require.NoError(t, err)
			assert.Equal(t, tc.want, gauges(t, md))
		})
	}
}

func TestScrapeRejectsWhatAgentV2Rejects(t *testing.T) {
	t.Setenv(hostProcEnv, "")
	for name, content := range map[string]string{
		"two fields":         "896\t201\n",
		"four fields":        "896\t201\t101478\t1\n",
		"space separated":    "896 201 101478\n",
		"non-numeric field":  "896\tx\t101478\n",
		"trailing tab":       "896\t201\t101478\t\n",
		"empty file":         "",
		"carriage return":    "896\t201\t101478\r\n",
		"empty middle field": "896\t\t101478\n",
	} {
		t.Run(name, func(t *testing.T) {
			s := newFileNrScraper(&Config{RootPath: writeHost(t, content)})
			md, err := s.scrape(context.Background())
			require.Error(t, err)
			assert.Zero(t, md.DataPointCount())
		})
	}
}

func TestScrapeMissingFile(t *testing.T) {
	t.Setenv(hostProcEnv, "")
	s := newFileNrScraper(&Config{RootPath: t.TempDir()})
	_, err := s.scrape(context.Background())
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFileNrPath(t *testing.T) {
	t.Setenv(hostProcEnv, "")
	assert.Equal(t, "/proc/sys/fs/file-nr", fileNrPath(""))
	assert.Equal(t, "/proc/sys/fs/file-nr", fileNrPath("/"))
	assert.Equal(t, "/hostfs/proc/sys/fs/file-nr", fileNrPath("/hostfs"))
	t.Setenv(hostProcEnv, "/host/proc")
	assert.Equal(t, "/host/proc/sys/fs/file-nr", fileNrPath("/hostfs"))
	assert.Equal(t, "/host/proc/sys/fs/file-nr", fileNrPath(""))
}
