#!/usr/bin/env bash
# Regenerates ../golden.json from Agent V2's kubelet check pod provider.
# Usage: generate.sh <stackstate-agent checkout>
# Runs in a temporary worktree of the checkout's HEAD; the checkout is not modified.
set -euo pipefail
agent=${1:?stackstate-agent checkout required}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
cleanup() {
  git -C "$agent" worktree remove --force "$work/agent" 2>/dev/null || true
  rm -rf "$work"
  git -C "$agent" worktree prune
}
trap cleanup EXIT
git -C "$agent" worktree add --quiet --detach "$work/agent" HEAD
cp "$here/golden_harness_test.go.txt" "$work/agent/pkg/collector/corechecks/containers/kubelet/provider/pod/zz_pod_golden_test.go"
cp "$here/golden_podlist.go.txt" "$work/agent/pkg/util/kubernetes/kubelet/zz_golden_podlist.go"
(cd "$work/agent" && GOLDEN_FIXTURE="$here/../pods.json" GOLDEN_OUTPUT="$here/../golden.json" GOLDEN_NOW=2026-12-08T12:00:00Z \
  go test -tags kubelet,test -run TestGeneratePodGolden -count=1 ./pkg/collector/corechecks/containers/kubelet/provider/pod/)
echo "golden file generated from stackstate-agent $(git -C "$agent" rev-parse --short HEAD)"
