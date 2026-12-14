# Agent V2-compatible file handle receiver

> [!NOTE]
> The Go module of this component is internal to SUSE Observability: its API and configuration can change in any release. Configure the collector as described in the [SUSE Observability documentation](https://documentation.suse.com/cloudnative/suse-observability/latest/en/setup/otel/overview.html).

`filenr` reads the kernel's `/proc/sys/fs/file-nr` and produces the series of
Agent V2's `file_handle` check
(`pkg/collector/corechecks/system/filehandles/file_handles.go` in
[stackstate-agent](https://github.com/StackVista/stackstate-agent)), with the
agent's names and values. hostmetrics has no equivalent.

## Configuration

| Key | Default | Description |
|---|---|---|
| `root_path` | empty | The host's root directory, as hostmetrics' `root_path`: file-nr is read from `$HOST_PROC` if set, else `<root_path>/proc`, else `/proc` |
| `collection_interval` | `15s` | The check interval |

## Series

All are double gauges without a unit, attributes or resource attributes.
`allocated`, `allocated_unused` and `max` are the three file-nr fields.

| Series | Value |
|---|---|
| `system.fs.file_handles.allocated` | allocated handles |
| `system.fs.file_handles.allocated_unused` | allocated but unused handles |
| `system.fs.file_handles.used` | `allocated - allocated_unused` |
| `system.fs.file_handles.in_use` | `(allocated - allocated_unused) / max` |
| `system.fs.file_handles.max` | the maximum, `fs.file-max` |

As in the agent, the file must hold exactly three tab-separated numbers after
its trailing newlines; otherwise the collection fails and sends nothing.
