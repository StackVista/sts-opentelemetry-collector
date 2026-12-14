import json
import os
from pathlib import PurePosixPath
import re
import subprocess

WORKFLOW = "build.yaml"
IMAGE = "quay.io/stackstate/sts-opentelemetry-collector"
PREFIX = "v"
IMAGE_SUFFIXES = ("", "-agent")
VERSION = re.compile(rf"{PREFIX}(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
CI_PATH = f".github/workflows/{WORKFLOW}"
IGNORED = {"renovate.json", ".gitignore", ".golangci.yaml", "mise.lock"}


def command(*args):
    return subprocess.check_output(args, text=True)


def github(path, *args):
    return command("gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}", *args)


def normalize(path, source):
    name = PurePosixPath(path).name
    if name in {"go.mod", "go.work"}:
        source = re.sub(r"(?m)^[ \t]*//[^\n]*", "", source)
        source = re.sub(r"(?m)^[ \t]*require[ \t]+\([^)]*\)", "", source)
        source = re.sub(r"(?m)^[ \t]*(?:go|toolchain|require)[ \t]+[^\n]*", "", source)
        return [line.strip() for line in source.splitlines() if line.strip()]
    if name.startswith("Dockerfile"):
        source = re.sub(
            r"(?m)^((?:FROM (?:--platform=\S+ )?|ARG BASE_IMAGE=)[\w./-]+):[\w.-]+(?:@sha256:[a-f0-9]{64})?(?=\s|$)",
            r"\1:VERSION",
            source,
        )
        return re.sub(
            r"(?m)^((?:ENV GOTOOLCHAIN=go|RUN go install go\.opentelemetry\.io/collector/cmd/builder@v))[\w.+-]+$",
            r"\1VERSION",
            source,
        )
    if path.endswith("-otel-builder.yaml"):
        return re.sub(
            r"(?m)^(\s*- (?:gomod: \S+|\S+ => \S+)) v[\w.+-]+$",
            r"\1 VERSION",
            source,
        )
    if path == "mise.toml":
        return re.sub(r'(?m)^(go = )"[\d.]+"$', r"\1VERSION", source)
    if path == CI_PATH:
        source = re.sub(r"(?m)^[ \t]*#[^\n]*\n", "", source)
        source = re.sub(
            r"(?m)^(\s*(?:-\s+)?uses: [\w./-]+)@[a-f0-9]{40}(?:[ \t]+#[^\n]*)?$",
            r"\1@VERSION",
            source,
        )
        source = re.sub(
            r"(?m)^([ \t]*(?:GO_VERSION: |GOLANGCI_LINT_VERSION: |runs-on: ubuntu-|"
            r"image: registry\.tooling\.stackstate\.io/quay/stackstate/clickhouse:|"
            r"go install google\.golang\.org/protobuf/cmd/protoc-gen-go@))v?[0-9][\w.+-]*",
            r"\1VERSION",
            source,
        )
        return re.sub(
            r"(?m)^([ \t]*(?:STACKSTATE_SCHEMA_REF_VERSION: |node: rancher/k3s@sha256:))[a-f0-9]+$",
            r"\1VERSION",
            source,
        )
    return None


def classify(base, candidate):
    maintenance = False
    application = []
    changes = command("git", "diff", "--no-renames", "--name-status", "-z", base, candidate)
    fields = changes.split("\0")
    for status, path in zip(fields[::2], fields[1::2]):
        file = PurePosixPath(path)
        name = file.name
        if path in IGNORED or path.startswith("docs/") or ("/" not in path and path.endswith((".md", ".adoc"))):
            continue
        if path.startswith(".github/") and path != CI_PATH:
            continue
        if name not in {"go.mod", "go.sum", "go.work", "go.work.sum"} and (
            name.endswith("_test.go") or "testdata" in file.parts[:-1] or path.startswith("test/")
        ):
            continue
        if status in {"A", "M", "D"} and name in {"go.sum", "go.work.sum"}:
            maintenance = True
            continue
        if status == "M":
            try:
                before = normalize(path, command("git", "show", f"{base}:{path}"))
                after = normalize(path, command("git", "show", f"{candidate}:{path}"))
            except UnicodeDecodeError:
                before = after = None
            if before is not None and before == after:
                maintenance = maintenance or path != CI_PATH
                continue
        application.append(path)
    return maintenance, application


def report(message, *, warning=False):
    if warning:
        escaped = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
        print(f"::warning::{escaped}")
    else:
        print(message)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
        print(message, file=stream)


def require_published(tag):
    for suffix in IMAGE_SUFFIXES:
        image = f"{IMAGE}:{tag}{suffix}"
        try:
            manifest = json.loads(command("docker", "buildx", "imagetools", "inspect", "--raw", image))
        except (subprocess.CalledProcessError, ValueError) as error:
            raise RuntimeError(f"Could not verify the published manifest for {image}") from error
        platforms = {
            (entry.get("platform", {}).get("os"), entry.get("platform", {}).get("architecture"))
            for entry in manifest.get("manifests", [])
        }
        if not {("linux", "amd64"), ("linux", "arm64")} <= platforms:
            raise RuntimeError(f"{image} needs both release architectures before issuing another tag")


def release():
    candidate = os.environ["GITHUB_SHA"]
    if github("git/ref/heads/main", "--jq", ".object.sha").strip() != candidate:
        report("Skipping: main advanced since this run was queued.")
        return

    tags = command("git", "tag", "--list").splitlines()
    versions = {tuple(map(int, match.groups())): tag for tag in tags if (match := VERSION.fullmatch(tag))}
    if not versions:
        raise RuntimeError("Create an initial release tag manually before enabling scheduled releases")
    current = max(versions)
    base = versions[current]
    base_ref = f"refs/tags/{base}"
    if subprocess.run(["git", "merge-base", "--is-ancestor", base_ref, candidate]).returncode != 0:
        message = f"Release blocked: tag {base} is outside main history. Verify the tag before releasing."
        report(message)
        raise SystemExit(1)

    try:
        require_published(base)
    except RuntimeError as error:
        message = f"Release blocked by tag {base}: {error}. Verify Quay and recover the tagged release before retrying."
        report(message)
        raise SystemExit(1) from error

    maintenance, application = classify(base_ref, candidate)
    scheduled = os.environ["GITHUB_EVENT_NAME"] == "schedule"
    if scheduled and application:
        report(
            f"Manual release required. Changes outside dependency and toolchain updates: {', '.join(application)}.",
            warning=True,
        )
        return
    if not maintenance and not application:
        report("No releasable changes.")
        return

    runs = json.loads(github(f"actions/workflows/{WORKFLOW}/runs?branch=main&event=push&head_sha={candidate}&per_page=1"))
    if not runs["workflow_runs"] or runs["workflow_runs"][0]["conclusion"] != "success":
        report(f"Skipping: main CI has not succeeded for {candidate}.")
        return

    parts = list(current)
    bump = "patch" if scheduled else os.environ["RELEASE_BUMP"]
    index = {"major": 0, "minor": 1, "patch": 2}[bump]
    parts[index] += 1
    parts[index + 1:] = [0] * (2 - index)
    tag = PREFIX + ".".join(map(str, parts))
    if github("git/ref/heads/main", "--jq", ".object.sha").strip() != candidate:
        report("Skipping: main advanced since this run was queued.")
        return

    github("git/refs", "-f", f"ref=refs/tags/{tag}", "-f", f"sha={candidate}")
    report(f"Created {tag} at {candidate}. If publication fails, dispatch {WORKFLOW} on this tag.")
    github(f"actions/workflows/{WORKFLOW}/dispatches", "-f", f"ref={tag}")


if __name__ == "__main__":
    release()
