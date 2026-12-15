# Agent V2-compatible kubelet pod metrics receiver

> [!NOTE]
> The Go module of this component is internal to SUSE Observability: its API and configuration can change in any release. Configure the collector as described in the [SUSE Observability documentation](https://documentation.suse.com/cloudnative/suse-observability/latest/en/setup/otel/overview.html).

`kubeletpodspec` reads the node's kubelet `/pods` and produces the series Agent
V2's kubelet check derives from it in its pod provider
(`pkg/collector/corechecks/containers/kubelet/provider/pod/provider.go` in
[stackstate-agent](https://github.com/StackVista/stackstate-agent)), with the
agent's names, values and series identity. Upstream OpenTelemetry has no
equivalent: kubeletstats reports usage, not the pod spec and state.

## Configuration

| Key | Default | Description |
|---|---|---|
| `endpoint` | `https://$KUBE_NODE_IP:10250` | Kubelet URL; https is assumed without a scheme |
| `auth_type` | `serviceAccount` | `serviceAccount` sends the pod's service account token, re-read as it rotates; `none` sends nothing |
| `ca_file` | the service account CA with `serviceAccount` | CA for the kubelet certificate, next to the system roots |
| `insecure_skip_verify` | `false` | Skip kubelet certificate verification |
| `pod_expiration_duration` | `15m` | Agent V2's `kubernetes_pod_expiration_duration`; `0` keeps every pod |
| `collection_interval` | `15s` | The check interval |
| `timeout` | `10s` | Timeout of one `/pods` request; must be positive |

It needs the kubelet's `nodes/proxy` permission, or `nodes/pods` with fine-grained kubelet authorization.

It shares its `/pods` reads with `k8simageid` when both have the same
`endpoint`, `auth_type`, `ca_file` and `insecure_skip_verify`: a response read
less than half the `collection_interval` ago, or a read in flight, is reused. A shared
read is bounded by the larger `timeout`. Each logs at start whether it created
or joined the shared client.

## Series

All are gauges without a unit; `reason` is the only data point attribute.

| Series | Agent V2 source | Cardinality |
|---|---|---|
| `kubernetes.<resource>.requests`, `kubernetes.<resource>.limits` | `generateContainerSpecMetrics` | high |
| `kubernetes.containers.restarts` | `generateContainerStatusMetrics` | orchestrator |
| `kubernetes.containers.state.waiting`, `.state.terminated`, `.last_state.waiting`, `.last_state.terminated` with `reason` | `generateContainerStatusMetrics` | orchestrator |
| `kubernetes.containers.running` | `runningAggregator.recordContainer` | low, counted |
| `kubernetes.pods.running` | `runningAggregator.recordPod` | low, counted |
| `kubernetes.pod.terminating.duration` | `generatePodTerminationMetric` | low |
| `kubernetes.pod.resize.pending` with `reason` | `generatePodResizeMetric` | high |
| `kubernetes.pods.expired` | `Provide`, from the pod list filter | none |

`<resource>` is every resource in the container spec, as named there: `cpu`,
`memory`, `ephemeral-storage`, `hugepages-2Mi`, `nvidia.com/gpu` and so on. The
reason series exist only for the reasons the agent lists, lowercased.

As in the agent:

- pods without a UID, container statuses without a `<runtime>://<id>` container
  ID and ephemeral containers are skipped; init containers are treated like the
  others;
- requests and limits come only from running and pending pods, and not from
  containers that terminated with `Completed`;
- container series need a namespace; pod counts do not;
- a pod counts as running when one of its containers has a running state with
  a start time;
- pods that are neither running nor pending are dropped, and counted as
  expired, once all their containers finished before the expiration cutoff.
  A pod without container statuses, including one without status, is expired;
- where two series get the same identity, the last value wins. Several
  terminating pods of one workload give one terminating duration.

## Attributes and cardinality

The resource attributes are the Agent V2 tagger tags at the series'
cardinality, as far as `/pods` carries them, under the names kubeletstats and
k8sattributes use, so the chart's Agent V2 label layer maps them:

- every series: `k8s.namespace.name`, `k8s.node.name`, the owner (`k8s.deployment.name`
  and `k8s.replicaset.name`, `k8s.daemonset.name`, `k8s.statefulset.name`,
  `k8s.job.name`, `k8s.cronjob.name`), the `kube_app_*` tags from the
  `app.kubernetes.io/*` labels and, for StatefulSet pods, `persistentvolumeclaim`
  (the last claim name, as the Receiver stores a repeated tag);
- container series add `k8s.container.name`, `container.image.name`,
  `container.image.tag` and `container.image.id`, which holds Agent V2's
  `image_id`: the kubelet's image ID in any format, without Docker's
  `docker-pullable://` prefix. The label layer maps it to `image_id`;
- orchestrator and high cardinality add `k8s.pod.name` and `k8s.pod.uid`;
  a CronJob's `k8s.job.name` is only here;
- high cardinality adds `container.id`.

So restarts keep one series across container restarts, and running counts
are per workload and container rather than per pod. Do not put `k8sattributes`
after the receiver: it adds `container.id` to every container resource, which
splits restarts and reason series per container run, and container metadata to
the pod resources of single-container pods.

Not reproduced, because `/pods` does not carry them or the chart adds them to
every series: `pod_phase`, `kube_qos`, `kube_priority_class`,
`kube_runtime_class`, `kube_service`, `kube_static_cpus` (from the kubelet
`/configz`), `kube_replication_controller`, labels and annotations as tags, and
the cluster name. Agent V2 also kept a removed pod's series for its 15-second
workloadmeta expiry, and reported its cached pods while the kubelet was
unreachable; the receiver sends nothing for a failed collection.

## Agent V2 golden

`testdata/golden.json` holds the gauges Agent V2's pod provider sends for
`testdata/pods.json` at the time in `generate.sh`, with workloadmeta fed by
the agent's own kubelet pod parser and pod list filter, and tags from the real
workloadmeta tagger collector. Regenerate it with
`testdata/agentgolden/generate.sh <stackstate-agent checkout>`.
`TestSeriesMatchAgentV2` requires the receiver to send the same series:
names, values and, through `agentTagAttributes`, tags. Without `/configz` the
harness has no `kube_static_cpus` tag.

`internal/ddcompat/kubernetes` is the agent's `pkg/util/kubernetes/helpers.go`
(Apache License 2.0), unchanged and excluded from linting.
