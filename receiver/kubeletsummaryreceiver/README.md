# Agent V2-compatible kubelet summary receiver

> [!NOTE]
> The Go module of this component is internal to SUSE Observability: its API and configuration can change in any release. Configure the collector as described in the [SUSE Observability documentation](https://documentation.suse.com/cloudnative/suse-observability/latest/en/setup/otel/overview.html).

`kubeletsummary` reads the node's kubelet `/stats/summary` and produces the
series of Agent V2's kubelet check summary provider
(`pkg/collector/corechecks/containers/kubelet/provider/summary/provider.go` in
[stackstate-agent](https://github.com/StackVista/stackstate-agent)) that
kubeletstats does not, with the agent's names and values. For now that is the
image filesystem, which kubeletstats does not read.

## Configuration

The connection settings are kubeletpodspec's.

| Key | Default | Description |
|---|---|---|
| `endpoint` | `https://$KUBE_NODE_IP:10250` | Kubelet URL; https is assumed without a scheme |
| `auth_type` | `serviceAccount` | `serviceAccount` sends the pod's service account token, re-read as it rotates; `none` sends nothing |
| `ca_file` | the service account CA with `serviceAccount` | CA for the kubelet certificate, next to the system roots |
| `insecure_skip_verify` | `false` | Skip kubelet certificate verification |
| `collection_interval` | `15s` | The check interval |
| `timeout` | `10s` | Timeout of one `/stats/summary` request |

It needs the kubelet's `nodes/stats` permission.

Only `node.runtime.imageFs` is decoded from the summary.

## Series

Double gauges without a unit, attributes or resource attributes: they are
host-level series, so the pipeline adds the node identity.

| Series | Value | Sent when |
|---|---|---|
| `kubernetes.node.image.filesystem.usage` | `node.runtime.imageFs.usedBytes`, in bytes | `usedBytes` is present |
| `kubernetes.node.image.filesystem.usage_pct` | `usedBytes / capacityBytes`, a fraction from 0 to 1 | both are present and `capacityBytes` is not 0 |

A failed collection sends nothing.
