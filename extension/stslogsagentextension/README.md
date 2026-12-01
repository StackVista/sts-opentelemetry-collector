# Logs agent extension

> [!NOTE]
> The Go module of this component is internal to SUSE Observability: its API and configuration can change in any release. Configure the collector as described in the [SUSE Observability documentation](https://documentation.suse.com/cloudnative/suse-observability/latest/en/setup/otel/overview.html).

`stslogsagent` defaults to fixed Promtail export with health probes and bounded
shutdown. This mode needs no discovery credentials, state files or native pipeline,
and makes no feature queries.

Fixed mode accepts one Filelog pipeline exporting directly to `stsk8slogs` with
its `delivery` settings, or two pipelines joined by `stslogsroute`. Set
`fixed_mode: native` to export OTLP without discovery; like discovery, it
requires three routed pipelines and makes no feature queries. `fixed_mode` is
rejected when discovery is enabled. Routed terminal exporters leave `delivery`
unset; the connector registers the shared delivery observer. A pipeline must
have one delivery owner, never both route and exporter wrappers.

Set `discovery_enabled: true` and configure `native_pipeline` on the route to
enable capability selection. Discovery settings remain on this extension. It
selects one logs destination at startup using the shared
Receiver client's authenticated feature query. A valid `otel-logs: true`
selects OTELNativeMode (OTLP export). A valid response without that capability
or with it set to false selects PromtailMode (Promtail-compatible export).
HTTP 404, malformed responses and temporary failures remaining after the bounded
query budget also select PromtailMode at startup. Authentication, configuration
and unexpected rejection errors fail startup.

Only `otel-logs` requires a boolean value; unrelated capabilities do not affect
selection. Configure the final Receiver URL: redirects are rejected, including
same-host redirects. Receiver proxying uses the explicit `proxy_url` setting.
Proxy authentication rejection (407), including HTTPS CONNECT, fails startup
as configuration failure. CONNECT 5xx responses retain temporary-failure fallback.

Discovery uses internal defaults: a 20s query budget, 5s attempts, at most three
attempts with 500ms initial and 2s maximum backoff, and polling every minute with
20% jitter. Three consecutive changed observations are required, with a ten-minute
restart cooldown. These controls are not exposed in Collector configuration.

The selected destination remains fixed. Polling starts after pipeline readiness.
A stable change requests SIGTERM after writing restart intent and the termination
message. Failed writes or signaling reset the observation sequence and impose
the same cooldown. The marker records intent, not successful shutdown. Kubernetes
restarts the container inside the same Pod, preserving the emptyDir checkpoint and
cooldown files. The restarted process queries the Receiver independently. Pod
replacement loses emptyDir state, so checkpoints and cooldown start fresh.
Missing state starts fresh; malformed or unreadable state fails startup.

`/live` stays successful during draining. `/ready` requires initialized pipelines
and no authentication failure or pending shutdown. Valid discovery restores
readiness after an authentication failure without changing the route.

Before receivers start, `NotifyConfig` validates both exporters' effective
retry/timeout bounds, disabled queues and the synchronous pipeline graph. Collector defaulting and
marshaling remove authored-value provenance; configuration fixtures separately
require explicit bounds. Filelog also requires `stanza.synchronousLogEmitter`.

Shutdown sets one absolute drain deadline without canceling admitted exports.
Final reporting combines synchronous delivery outcomes with the selected exporter's
stopped status. It reports export completion only; it does not verify Filelog
checkpoint persistence. Admitted synchronous calls must finish before successful
shutdown. The controller stores no credentials or log payloads in its state.

Restart callbacks run outside the controller lock and polling goroutine. Shutdown
joins polling and intent writes, but cannot join the callback because it may call
Shutdown itself. Shutdown before callback dispatch suppresses the signal; once
dispatched, a callback can finish concurrently with shutdown. A failed callback
resets observations without clearing shutdown or changing the selected route.

Go modes are named `PromtailMode` and `OTELNativeMode`. State, structured mode
fields and telemetry use `promtail` and `native`. Configuration uses
`promtail_pipeline` and `native_pipeline`; fixture IDs are `promtail`/`otel_native`.

Set `delivery_mode: durable_queue` only with `discovery_enabled: false` and
`fixed_mode: native` to retain native OTLP delivery in a persistent exporterhelper
queue. The controller validates separate fsynced delivery/checkpoint storage,
unlimited native/Filelog retry elapsed time, bounded attempts and nonblocking
queue admission. This mode acknowledges durable local enqueue; delivery
accounting and drain completion do not establish remote hot/cold completion or an
empty queue. The synchronous defaults remain unchanged.

The Collector's effective snapshot omits an enabled optional queue's flag and
loses the private queue sizer representation. Validation combines the effective
queue with the unexpanded authored sizer, accepting its known request default or
literal `requests`; dynamic sizer overrides are unsupported. Other queue/storage
bounds are checked against the effective configuration.

See [durable delivery semantics](../../common/logsagent/README.md#opt-in-native-durable-queue)
and the [restart qualification](../../test/ingestion/README.md).
