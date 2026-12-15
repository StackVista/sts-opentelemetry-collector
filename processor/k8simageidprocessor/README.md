# Container image ID processor

> [!NOTE]
> The Go module of this component is internal to SUSE Observability: its API and configuration can change in any release. Configure the collector as described in the [SUSE Observability documentation](https://documentation.suse.com/cloudnative/suse-observability/latest/en/setup/otel/overview.html).

`k8simageid` sets `container.image.id` on container resources to the Pod's
container status `imageID`, without Docker's `docker-pullable://` prefix. That
is Agent V2's `image_id` tag
(`comp/core/workloadmeta/collectors/util/kubelet.go` in
[stackstate-agent](https://github.com/StackVista/stackstate-agent)).

k8sattributes has no `container.image.id`. Its `container.image.repo_digests`
holds only `repo@sha256:` references, so containers whose `imageID` is a bare
`sha256:` digest, such as locally loaded images, get no image ID from it.

## Configuration

It reads the node's kubelet `/pods`, as Agent V2 does, rather than watching
Pods through the API server. The kubelet settings match `kubeletpodspec`'s.

| Key | Default | Description |
|---|---|---|
| `endpoint` | `https://$KUBE_NODE_IP:10250` | Kubelet URL; https is assumed without a scheme |
| `auth_type` | `serviceAccount` | `serviceAccount` sends the pod's service account token, re-read as it rotates; `none` sends nothing |
| `ca_file` | the service account CA with `serviceAccount` | CA for the kubelet certificate, next to the system roots |
| `insecure_skip_verify` | `false` | Skip kubelet certificate verification |
| `timeout` | `10s` | Timeout of one `/pods` request |
| `refresh_interval` | `5s` | How often `/pods` is read; Agent V2's workloadmeta also reads it every 5s |
| `wait_for_metadata` | `false` | Fail to start unless a `/pods` read succeeds within `wait_for_metadata_timeout` |
| `wait_for_metadata_timeout` | `10s` | |
| `pod_delete_grace_period` | `120s` | How long the image IDs of a Pod that left `/pods` stay available by `k8s.pod.uid` |

It needs the kubelet's `nodes/proxy` permission, or `nodes/pods` with
fine-grained kubelet authorization. A failed read is logged as a warning and
keeps the Pods from the last successful read.

It shares its `/pods` reads with `kubeletpodspec` when both have the same
`endpoint`, `auth_type`, `ca_file` and `insecure_skip_verify`: a response read
less than half the `refresh_interval` ago, or a read in flight, is reused. A shared
read is bounded by the larger `timeout`. Each logs at start whether it created
or joined the shared client.

## Matching

A resource gets `container.image.id` when it has `k8s.container.name` and no
`container.image.id` yet. Its Pod is found by `k8s.pod.uid` or, without one,
by `k8s.namespace.name` and `k8s.pod.name`. Init, regular and ephemeral
container statuses are used; a status without an `imageID` sets nothing.

A Pod that left `/pods` is matched only by `k8s.pod.uid`: its name may
already belong to a replacement, such as a StatefulSet Pod recreated under the
same name. Set `k8s.pod.uid` where the source has it.

Place it before k8sattributes: k8sattributes copies a single-container Pod's
container name onto its Pod-level resources.
