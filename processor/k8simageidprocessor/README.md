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

| Key | Default | Description |
|---|---|---|
| `node_name` | required | Watch only the Pods on this node, usually `${env:KUBE_NODE_NAME}` |
| `auth_type` | `serviceAccount` | `serviceAccount`, `kubeConfig` or `none`, as for k8sattributes |
| `wait_for_metadata` | `false` | Fail to start unless the Pod cache syncs within `wait_for_metadata_timeout` |
| `wait_for_metadata_timeout` | `10s` | |
| `pod_delete_grace_period` | `120s` | How long a deleted Pod's image IDs stay available |

It needs `get`, `list` and `watch` on `pods`.

## Matching

A resource gets `container.image.id` when it has `k8s.container.name` and no
`container.image.id` yet. Its Pod is found by `k8s.pod.uid` or, without one,
by `k8s.namespace.name` and `k8s.pod.name`. Init, regular and ephemeral
container statuses are used; a status without an `imageID` sets nothing.

Place it before k8sattributes: k8sattributes copies a single-container Pod's
container name onto its Pod-level resources.
