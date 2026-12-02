#!/usr/bin/env python3
"""Prepare pinned upstream modules with the local entity-relationship patch."""
import json
import os
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parent
BUILD = ROOT.parent / "scratch" / "producer-build"
MODULES = {
    "experimentalmetricmetadata": (
        "github.com/open-telemetry/opentelemetry-collector-contrib/pkg/experimentalmetricmetadata",
        "h1:xdV604OmrQi4Hg2mXRrIFPTKizxHmVP0ccot2GP3pNU=",
    ),
    "k8sclusterreceiver": (
        "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver",
        "h1:/jQxarpSeQYPYf6fjtRB8a+KHt6ClBAP4FWE2Vhdre0=",
    ),
}


def replace_once(path, before, after):
    text = path.read_text()
    if text.count(before) != 1:
        raise RuntimeError(f"Upstream source mismatch: {path}")
    path.write_text(text.replace(before, after, 1))


def main():
    BUILD.mkdir(parents=True, exist_ok=True)
    for name, (module, checksum) in MODULES.items():
        result = subprocess.check_output(
            ["go", "mod", "download", "-json", f"{module}@v0.164.1"],
            env={**os.environ, "GOWORK": "off"}, text=True,
        )
        info = json.loads(result)
        if info["Sum"] != checksum:
            raise RuntimeError(f"Module checksum mismatch: {module}")
        target = BUILD / name
        if target.exists():
            raise RuntimeError(f"Build directory already exists: {target}")
        shutil.copytree(info["Dir"], target)
        target.chmod(0o755)
        for path in target.rglob("*"):
            path.chmod(0o755 if path.is_dir() else 0o644)
        shutil.copytree(ROOT / "overrides" / name, target, dirs_exist_ok=True)
        env = {**os.environ, "GOWORK": "off"}
        mod = json.loads(subprocess.check_output(["go", "mod", "edit", "-json"], cwd=target, env=env))
        for replacement in mod.get("Replace") or []:
            if not replacement["New"].get("Version"):
                subprocess.run(
                    ["go", "mod", "edit", "-dropreplace=" + replacement["Old"]["Path"]],
                    cwd=target, env=env, check=True,
                )

    receiver = BUILD / "k8sclusterreceiver"
    model = receiver / "internal/metadata/metadata.go"
    replace_once(model, "Metadata map[string]string\n", "Metadata map[string]string\n\tRelationships []metadataPkg.EntityRelationship\n\tResourceBody *pcommon.Map\n\tBodyProfile string\n")
    replace_once(model, '"time"', '\"time\"\n\t\"go.opentelemetry.io/collector/pdata/pcommon\"')
    adapter = receiver / "internal/metadata/entities.go"
    replace_once(adapter, "state.SetEntityType(newObj.EntityType)", "state.SetEntityType(newObj.EntityType)\n\t\tstate.SetRelationships(newObj.Relationships)\n\t\tif newObj.ResourceBody != nil { state.SetResourceBody(*newObj.ResourceBody, newObj.BodyProfile) }")
    config = receiver / "config.go"
    replace_once(config, "type Config struct {", 'type Config struct {\n\tEmitPodResourceBody bool `mapstructure:"emit_pod_resource_body"`')
    watcher = receiver / "watcher.go"
    replace_once(watcher, 'apierrors "k8s.io/apimachinery/pkg/api/errors"', 'apierrors "k8s.io/apimachinery/pkg/api/errors"\n\tmetav1 "k8s.io/apimachinery/pkg/apis/meta/v1"')
    replace_once(watcher, "informer.SetTransform(transformObject)", "informer.SetTransform(rw.transformObject)")
    declaration = "func (rw *resourceWatcher) objMetadata(obj any) map[experimentalmetricmetadata.ResourceID]*metadata.KubernetesMetadata {"
    replace_once(watcher, declaration, """func (rw *resourceWatcher) objMetadata(obj any) map[experimentalmetricmetadata.ResourceID]*metadata.KubernetesMetadata {
    entities := rw.objectMetadata(obj)
    if rw.entityLogConsumer != nil {
        if object, ok := obj.(metav1.Object); ok {
            metadata.PopulateRelationships(object, entities, rw.metadataStore)
        }
        if object, ok := obj.(*corev1.Pod); ok && rw.config.EmitPodResourceBody {
            pod.PopulateResourceBody(object, entities, rw.logger)
        }
    }
    return entities
}

func (rw *resourceWatcher) objectMetadata(obj any) map[experimentalmetricmetadata.ResourceID]*metadata.KubernetesMetadata {""")
    subprocess.run(["gofmt", "-w", str(receiver), str(BUILD / "experimentalmetricmetadata")], check=True)
    (BUILD / "go.work").write_text(
        "go 1.27.0\n\nuse (\n ./experimentalmetricmetadata\n ./k8sclusterreceiver\n)\n"
    )
    print(f"Prepared patched modules in {BUILD}")


if __name__ == "__main__":
    main()
