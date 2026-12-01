//nolint:goconst // Keep each delivery-mode fixture explicit.
package stslogsagentextension_test

import (
	"testing"

	"github.com/stackvista/sts-opentelemetry-collector/common/logsagent"
	"github.com/stackvista/sts-opentelemetry-collector/extension/stslogsagentextension"
)

func TestDurableModeRequiresFixedNative(t *testing.T) {
	for _, cfg := range []stslogsagentextension.Config{
		{HealthEndpoint: "127.0.0.1:13133", DeliveryMode: "durable_queue"},
		{HealthEndpoint: "127.0.0.1:13133", DeliveryMode: "durable_queue", FixedMode: logsagent.PromtailMode},
		{HealthEndpoint: "127.0.0.1:13133", DeliveryMode: "durable_queue", FixedMode: logsagent.OTELNativeMode, DiscoveryEnabled: true},
		{HealthEndpoint: "127.0.0.1:13133", DeliveryMode: "unknown"},
	} {
		if err := cfg.Validate(); err == nil {
			t.Fatal("unsupported delivery mode accepted")
		}
	}
	cfg := stslogsagentextension.Config{
		HealthEndpoint: "127.0.0.1:13133", DeliveryMode: "durable_queue", FixedMode: logsagent.OTELNativeMode,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}
