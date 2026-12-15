# Experimental entity-event producer

This build is only for the `hack-entity-events` experiment. Do not merge it.

The upstream `k8s_cluster` receiver emits entity identities and descriptions but
omits `entity.relationships`. This patch adds owner relationships, container-to-pod
relationships, namespace membership, and pod scheduling relationships. It resolves
namespace and node names to UIDs through the existing informer cache. Missing
targets are retried during periodic metadata resync. No persistent state is added.

`prepare.py` verifies pinned upstream module checksums, copies the modules to
`../scratch/producer-build`, removes monorepo-relative dependency replacements,
and applies the local additions. Downloaded upstream modules retain their licenses.
The standalone builder replaces only the two patched modules. Product server and
agent distributions remain on their existing module graphs.

The dedicated workflow tests both modules, builds amd64 and arm64 BCI images, validates their
configuration, and uses the existing image pipeline to scan, sign and publish an
experiment-specific tag. Secret scanning blocks publication; vulnerability
findings use the shared pipeline's inform policy.

Relationship descriptors follow the detailed OTel entity-events schema:
`relationship.type`, target `entity.type`, and the complete target `entity.id` map.
Each state carries the current relationship set; omitted relationships mean none.
Legacy event encoding remains unchanged.

## Optional pod resource body

`emit_pod_resource_body: true` includes an allowlisted Pod resource in the entity
state LogRecord body, marked by `suse.entity.body.profile=k8s.pod.resource.v1`.
It preserves configuration and runtime status needed for the experiment's drawers.
It excludes annotations, environment variables, commands, arguments and free-text
container messages. Bodies above 64 KiB are omitted without dropping the entity.
The option defaults to false. This profile is an experiment extension, not an
OpenTelemetry entity-events body convention.
