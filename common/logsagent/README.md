# Logs agent delivery

Delivery controls admission and completion of synchronous Filelog exports.
Its purpose is to let admitted exports finish during receiver shutdown while
keeping their concurrency, exported chunk size and execution time bounded.
The properties below describe the default `synchronous` delivery mode.

## Properties

- **Completion is synchronous.** An admitted call returns after the downstream
  exporter finishes, including its retries. Returning success does not merely
  mean that work was placed in a queue.
- **Admitted work is bounded.** At most `max_concurrent_calls` exports run
  concurrently. Saturation rejects a call immediately instead of building a
  waiting queue. Oversized records are dropped individually; their healthy
  neighbours remain eligible for export. Larger batches are split into bounded
  chunks and sent sequentially. Record size includes resource and scope metadata.
  Splitting builds one chunk at a time and conservatively counts shared metadata
  per record. Fitting batches without oversized records keep the direct path.
  The original input remains in memory: these limits bound exported chunks,
  not admitted input size or total process memory. Filelog and container
  recombination limits remain necessary.
- **Receiver cancellation does not abandon admitted work.** Delivery preserves
  context values but replaces the caller's cancellation and deadline with its
  own deadline. A receiver stopping during an export request therefore does not
  cancel that export before it can finish within its delivery budget.
- **Retries have one owner and a finite budget.** Exporter-helper owns retries;
  delivery does not retry the call again. Each chunk uses exporter-helper retries
  within the original call's single absolute deadline. A terminal chunk failure
  or expired deadline stops further sends; previously acknowledged chunks are
  never replayed by delivery. The validated retry window, attempt
  timeout and shutdown allowance must fit within `export_lifetime`. The
  downstream exporter receives an absolute deadline and must honor it.
- **Shutdown cannot keep extending the drain.** The `stslogsagent` extension
  clears readiness and fixes one absolute drain deadline. Already admitted
  calls retain their deadlines. Late calls are admitted only when the remaining
  drain budget covers the retry bound, and their deadlines cannot exceed the
  drain deadline. Delivery shutdown then closes admission and waits for
  admitted calls before exporter-helper's retry sender is stopped.
  A canceled exporter shutdown still joins calls under their existing deadlines
  and runs cleanup once; its cancellation and any cleanup error are returned.
- **The final result remains visible.** Every admitted call is accounted for
  until it returns; rejected calls are counted separately. The final drain
  report considers failures, rejections, outstanding calls and exporter status.
  Zero outstanding calls alone is insufficient to report a successful drain.
  `stslogsagent.export_records` distinguishes completed, failed, dropped and
  unsent records. Completed counts records in successful downstream calls;
  exporter validation can still filter records and reports its own drop metrics. A call with any oversized drops returns a permanent error after
  sending its valid records, unless an export error or deadline interrupts it.
  Dropped records therefore cannot make a partially successful call appear fully
  acknowledged.

## Required pipeline and configuration

The fixed Promtail pipeline is:

```text
Filelog → synchronous processors → Delivery → exporter-helper → protocol sender
```

Capability-routed configuration inserts `stslogsroute` after the synchronous
processors. It owns the shared delivery and selects one Promtail or native OTLP
terminal exporter. Direct configuration gives delivery to `stsk8slogs`; a
pipeline must never use both delivery wrappers.

Filelog retries, exporter queues and asynchronous processors are disabled so
that this completion accounting covers the complete export. Checkpoint storage
must not silently recreate corrupt state. `max_concurrent_calls` must cover
Filelog concurrency plus two additional calls. The
[fixed fixture](../../test/validate/configs/promtail-logs-agent.yaml) and
[routed fixture](../../test/validate/configs/logs-agent.yaml) show the required
shape and explicit bounds.

| Field | Meaning |
| --- | --- |
| `controller_extension` | Enabled `stslogsagent` extension that coordinates delivery. |
| `max_concurrent_calls` | Maximum admitted synchronous exports. |
| `max_record_bytes` | Maximum encoded OTLP size of one record and its resource/scope overhead. |
| `max_request_bytes` | Maximum encoded OTLP size of each exported chunk. |
| `export_lifetime` | Maximum duration for one admitted export, including retries. |

## Limits of these properties

`acknowledged` means that the synchronous exporter returned success within the
delivery deadline. It does not establish durable Receiver storage or prove that
every input record was accepted by the backend.

There is no durable payload queue or guarantee of loss-free delivery. Oversize
records, exhausted retries and admission or drain rejection can lose records.
Although saturation and drain rejection return retryable errors, the configured
Filelog receiver does not retry them.

There is no exactly-once guarantee. Retrying after a lost response or partial
backend write can duplicate records. Filelog checkpoints track read progress,
not backend acknowledgement, and replay can also duplicate records. A successful
drain does not establish checkpoint persistence.

[Delivery tests](delivery_test.go) exercise admission, cancellation, deadlines
and shutdown; [exporter-helper tests](delivery_helper_test.go) exercise the retry
outcomes observed by delivery.

## Opt-in native durable queue

With `delivery_mode: durable_queue` on `stslogsagent`, delivery waits for local
durable enqueue instead of remote storage completion. This mode requires fixed
native OTLP (`discovery_enabled: false`, `fixed_mode: native`), the existing
route connector, and a native exporterhelper persistent queue. Capability
selection and Promtail delivery remain synchronous.

The native queue uses a separate enabled `file_storage` extension with
`fsync: true`, `recreate: false`, an absolute directory distinct from checkpoint
storage, bounded queue size/consumer count, `block_on_overflow: false`, and
`wait_for_result: false`. Persistent queues cannot wait for remote results.
Queue batching and asynchronous pipeline processors remain disabled.
The native exporter has bounded attempt timeouts and unlimited elapsed retries
(`max_elapsed_time: 0s`). Filelog also retries admission failures without an
elapsed-time limit and stores checkpoints with fsync enabled.

`acknowledged`, completed records and the delivery drain report mean durable
local admission in this mode. They do not mean the platform has completed its
hot/cold writes, or that the exporter queue is empty. Exporterhelper retains the
payload until a successful platform intake response. The platform archives logs
asynchronously; a cold-storage failure does not trigger replay from the agent.

Use persistent node disk for delivery, checkpoints and controller state. A
restart with retained disk replays accepted requests and retries unadmitted file
records; duplicates are allowed. Permanent disk loss, invalid/oversized records
and permanent downstream rejections are outside this durability guarantee.
The [process qualification harness](../../test/ingestion/README.md) exercises
outage, queue saturation, SIGKILL and replay across restart.
