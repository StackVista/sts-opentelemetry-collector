package logsagent_test

import (
	"testing"

	"github.com/stackvista/sts-opentelemetry-collector/common/logsagent"
	"go.opentelemetry.io/collector/confmap"
)

func durableFixture(t *testing.T) map[string]any {
	t.Helper()
	values := fixtureMap(t, pipelineFixture)
	for path, value := range map[string]any{
		"extensions::stslogsagent/logs::discovery_enabled": false,
		"extensions::stslogsagent/logs::fixed_mode":        "native",
		"extensions::stslogsagent/logs::delivery_mode":     "durable_queue",
		"extensions::file_storage/logs::fsync":             true,
		"extensions::file_storage/delivery": map[string]any{
			"directory": "/tmp/logs-delivery", "recreate": false, "fsync": true,
		},
		"service::extensions": []string{"file_storage/logs", "file_storage/delivery", "stslogsagent/logs"},
		"receivers::filelog/pods::retry_on_failure": map[string]any{
			"enabled": true, "max_elapsed_time": "0s",
		},
		"exporters::otlp_http/otel_native::retry_on_failure::max_elapsed_time": "0s",
		"exporters::otlp_http/otel_native::sending_queue": map[string]any{
			"enabled": true, "storage": "file_storage/delivery", "queue_size": 10,
			"num_consumers": 2, "wait_for_result": false, "block_on_overflow": false,
		},
	} {
		fixtureSet(t, values, path, value)
	}
	return values
}

func TestDurableNativeDeliveryValidation(t *testing.T) {
	values := durableFixture(t)
	cfg, err := logsagent.ValidatePipelineConfig(confmap.NewFromStringMap(values))
	if err != nil || cfg.DeliveryMode != "durable_queue" {
		t.Fatalf("durable route rejected: %+v %v", cfg, err)
	}
	for name, change := range map[string]struct {
		path  string
		value any
	}{
		"auto mode":             {"extensions::stslogsagent/logs::discovery_enabled", true},
		"promtail mode":         {"extensions::stslogsagent/logs::fixed_mode", "promtail"},
		"unknown mode":          {"extensions::stslogsagent/logs::delivery_mode", "unknown"},
		"finite receiver retry": {"receivers::filelog/pods::retry_on_failure::max_elapsed_time", "1m"},
		"receiver abandonment":  {"receivers::filelog/pods::retry_on_failure::enabled", false},
		"checkpoint fsync":      {"extensions::file_storage/logs::fsync", false},
		"storage fsync":         {"extensions::file_storage/delivery::fsync", false},
		"storage recreate":      {"extensions::file_storage/delivery::recreate", true},
		"same storage":          {"exporters::otlp_http/otel_native::sending_queue::storage", "file_storage/logs"},
		"same directory":        {"extensions::file_storage/delivery::directory", "/tmp/logs-checkpoints"},
		"aliased directory":     {"extensions::file_storage/delivery::directory", "/tmp/cache/../logs-checkpoints/"},
		"relative directory":    {"extensions::file_storage/delivery::directory", "relative"},
		"result waiting":        {"exporters::otlp_http/otel_native::sending_queue::wait_for_result", true},
		"overflow waiting":      {"exporters::otlp_http/otel_native::sending_queue::block_on_overflow", true},
		"memory queue":          {"exporters::otlp_http/otel_native::sending_queue::storage", ""},
		"finite exporter retry": {"exporters::otlp_http/otel_native::retry_on_failure::max_elapsed_time", "5m"},
		"no exporter retry":     {"exporters::otlp_http/otel_native::retry_on_failure::enabled", false},
		"zero queue":            {"exporters::otlp_http/otel_native::sending_queue::queue_size", 0},
		"zero consumers":        {"exporters::otlp_http/otel_native::sending_queue::num_consumers", 0},
		"queue batching":        {"exporters::otlp_http/otel_native::sending_queue::batch", map[string]any{}},
		"batch processor":       {"service::pipelines::logs/input::processors", []string{"batch"}},
	} {
		t.Run(name, func(t *testing.T) {
			values := durableFixture(t)
			fixtureSet(t, values, change.path, change.value)
			if _, err := logsagent.ValidatePipelineConfig(confmap.NewFromStringMap(values)); err == nil {
				t.Fatal("unsafe durable configuration accepted")
			}
		})
	}
}

func TestDurableEffectiveQueueRetainsAuthoredSizerValidation(t *testing.T) {
	for _, sizer := range []string{"", "requests", "bytes", "items", "${env:FIXTURE_SIZER}"} {
		t.Run(sizer, func(t *testing.T) {
			authored := durableFixture(t)
			if sizer != "" {
				fixtureSet(t, authored, "exporters::otlp_http/otel_native::sending_queue::sizer", sizer)
			}
			effective := durableFixture(t)
			fixtureDelete(t, effective, "exporters::otlp_http/otel_native::sending_queue::enabled")
			fixtureSet(t, effective, "exporters::otlp_http/otel_native::sending_queue::sizer", map[string]any{})
			_, err := logsagent.ValidatePipelineConfigSnapshot(
				confmap.NewFromStringMap(effective), confmap.NewFromStringMap(authored))
			if (err == nil) != (sizer == "" || sizer == "requests") {
				t.Fatalf("unexpected authored sizer validation: %v", err)
			}
		})
	}
}
