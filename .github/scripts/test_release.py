import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import release


class ClassifyTests(unittest.TestCase):
    def setUp(self):
        repository = tempfile.TemporaryDirectory()
        self.addCleanup(repository.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(repository.name)
        release.command("git", "init", "--quiet")

    def tree(self, files):
        for name, content in files.items():
            path = Path(name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content if isinstance(content, bytes) else content.encode())
        release.command("git", "add", ".")
        return release.command("git", "write-tree").strip()

    def test_ci_pins_and_comments_do_not_trigger_publication(self):
        workflow = (
            "jobs:\n"
            + "  uses: actions/checkout@" + "a" * 40 + " # v1\n"
            + "  runs-on: ubuntu-24.04\n"
            + "  STACKSTATE_SCHEMA_REF_VERSION: " + "b" * 40 + "\n"
            + "  node: rancher/k3s@sha256:" + "c" * 64 + "\n"
            + "    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.8\n"
        )
        changed = (
            workflow.replace("a" * 40 + " # v1", "d" * 40 + " # v2")
            .replace("ubuntu-24.04", "ubuntu-26.04")
            .replace("b" * 40, "e" * 40)
            .replace("c" * 64, "f" * 64)
            .replace("v1.36.8", "v1.36.9")
        )
        base = self.tree({release.CI_PATH: workflow})
        ci_only = self.tree({release.CI_PATH: "# CI notes\n" + changed})
        self.assertEqual(release.classify(base, ci_only), (False, []))
        structural = self.tree({release.CI_PATH: changed + "  run: make publish\n"})
        self.assertEqual(release.classify(base, structural), (False, [release.CI_PATH]))

    def test_dependency_edits_with_source_or_binary_changes(self):
        module = "module example.org/service\n\ngo 1.27.4\n"
        base = self.tree({"go.mod": module, "asset.bin": bytes([255])})
        dependencies = self.tree({"go.mod": module.replace("1.27.4", "1.27.5")})
        self.assertEqual(release.classify(base, dependencies), (True, []))
        with_source = self.tree({"main.go": "package main\n", "asset.bin": bytes([254])})
        self.assertEqual(release.classify(base, with_source), (True, ["asset.bin", "main.go"]))

    def test_module_replacements_and_exclusions_require_manual_release(self):
        module = "module example.org/service\n\nrequire example.org/dep v1.2.3\n"
        base = self.tree({"go.mod": module, "go.sum": "old\n"})
        dependency = self.tree({"go.mod": module.replace("v1.2.3", "v1.2.4"), "go.sum": "new\n"})
        self.assertEqual(release.classify(base, dependency), (True, []))

        for directive in (
            "replace example.org/dep => ../fork",
            "replace (\n\texample.org/dep => example.org/fork v1.2.3\n)",
            "exclude example.org/dep v1.2.3",
        ):
            with self.subTest(directive=directive):
                candidate = self.tree({"go.mod": module + "\n" + directive + "\n"})
                self.assertEqual(release.classify(base, candidate), (True, ["go.mod"]))

    def test_test_sources_and_fixtures_do_not_block_dependency_releases(self):
        files = {
            "go.sum": "old\n",
            "receiver/receiver_test.go": "old test",
            "receiver/testdata/fixture.json": "old fixture",
            "test/e2e/harness/collector.go": "old harness",
            "test/e2e/go.mod": "module example.org/test\n",
        }
        base = self.tree(files)
        fixtures = self.tree({
            "receiver/receiver_test.go": "new test",
            "receiver/testdata/fixture.json": "new fixture",
            "test/e2e/harness/collector.go": "new harness",
        })
        self.assertEqual(release.classify(base, fixtures), (False, []))
        dependencies = self.tree({"go.sum": "new\n"})
        self.assertEqual(release.classify(base, dependencies), (True, []))
        replacement = self.tree({"test/e2e/go.mod": files["test/e2e/go.mod"] + "replace example.org/dep => ../fork\n"})
        self.assertEqual(release.classify(base, replacement), (True, ["test/e2e/go.mod"]))


class ReleaseTests(unittest.TestCase):
    candidate = "a" * 40
    base = release.PREFIX + "1.2.9"

    def setUp(self):
        self.enterContext(patch.dict(os.environ, GITHUB_SHA=self.candidate, GITHUB_EVENT_NAME="schedule"))
        self.enterContext(patch.object(release, "command", return_value=self.base + "\n"))
        self.ancestor = self.enterContext(patch.object(release.subprocess, "run"))
        self.ancestor.return_value.returncode = 0
        self.report = self.enterContext(patch.object(release, "report"))
        self.published = self.enterContext(patch.object(release, "require_published"))
        self.classify = self.enterContext(patch.object(release, "classify", return_value=(True, [])))
        self.github = self.enterContext(patch.object(release, "github", side_effect=self.fake_api))
        self.ci_conclusion = "success"

    def fake_api(self, path, *_args):
        if path == "git/ref/heads/main":
            return self.candidate + "\n"
        if "/runs?" in path:
            return json.dumps({"workflow_runs": [{"conclusion": self.ci_conclusion}]})
        return ""

    def writes(self):
        return [
            call.args for call in self.github.call_args_list
            if call.args[0] == "git/refs" or call.args[0].endswith("/dispatches")
        ]

    def test_create_tag_and_dispatch_exact_validated_revision(self):
        release.release()
        tag = release.PREFIX + "1.2.10"
        self.assertEqual(self.writes(), [
            ("git/refs", "-f", f"ref=refs/tags/{tag}", "-f", f"sha={self.candidate}"),
            (f"actions/workflows/{release.WORKFLOW}/dispatches", "-f", f"ref={tag}"),
        ])

    def test_no_release_for_ci_only_application_or_failed_checks(self):
        for changes, conclusion in [((False, []), "success"), ((True, ["main.go"]), "success"), ((True, []), "failure")]:
            with self.subTest(changes=changes, conclusion=conclusion):
                self.classify.return_value = changes
                self.ci_conclusion = conclusion
                release.release()
                self.assertEqual(self.writes(), [])

    def test_application_changes_emit_a_warning(self):
        self.classify.return_value = (True, ["main.go"])
        release.release()
        self.assertIn("main.go", self.report.call_args.args[0])
        self.assertEqual(self.report.call_args.kwargs, {"warning": True})
        self.assertEqual(self.writes(), [])

    def test_manual_release_can_bump_minor_for_application_changes(self):
        self.classify.return_value = (False, ["main.go"])
        with patch.dict(os.environ, GITHUB_EVENT_NAME="workflow_dispatch", RELEASE_BUMP="minor"):
            release.release()
        tag = release.PREFIX + "1.3.0"
        self.assertEqual(self.writes()[-1], (f"actions/workflows/{release.WORKFLOW}/dispatches", "-f", f"ref={tag}"))

    def test_main_advancing_during_selection_prevents_tagging(self):
        revisions = iter((self.candidate, "b" * 40))

        def api(path, *args):
            if path == "git/ref/heads/main":
                return next(revisions)
            return self.fake_api(path, *args)

        self.github.side_effect = api
        release.release()
        self.assertIn("main advanced", self.report.call_args.args[0])
        self.assertEqual(self.writes(), [])

    def test_unpublished_tag_blocks_even_without_new_changes(self):
        self.published.side_effect = RuntimeError("manifest unavailable")
        self.classify.return_value = (False, [])
        with self.assertRaises(SystemExit):
            release.release()
        self.assertIn(self.base, self.report.call_args.args[0])
        self.assertIn("recover", self.report.call_args.args[0])
        self.classify.assert_not_called()
        self.assertEqual(self.writes(), [])

    def test_tag_outside_main_fails_with_tag_in_summary(self):
        self.ancestor.return_value.returncode = 1
        with self.assertRaises(SystemExit):
            release.release()
        self.assertIn(f"tag {self.base} is outside main history", self.report.call_args.args[0])
        self.published.assert_not_called()
        self.assertEqual(self.writes(), [])


class RegistryTests(unittest.TestCase):
    tag = release.PREFIX + "1.2.9"

    def test_registry_read_error_names_missing_manifest(self):
        failed = subprocess.CalledProcessError(1, ["docker"])
        with patch.object(release, "command", side_effect=failed):
            with self.assertRaisesRegex(RuntimeError, f"published manifest for {release.IMAGE}"):
                release.require_published(self.tag)

    def test_all_image_variants_need_both_architectures(self):
        complete = json.dumps({"manifests": [
            {"platform": {"os": "linux", "architecture": arch}}
            for arch in ("amd64", "arm64")
        ]})
        partial = '{"manifests": [{"platform": {"os": "linux", "architecture": "amd64"}}]}'
        manifests = [complete] * (len(release.IMAGE_SUFFIXES) - 1) + [partial]
        with patch.object(release, "command", side_effect=manifests) as command:
            with self.assertRaisesRegex(RuntimeError, "needs both release architectures"):
                release.require_published(self.tag)
        self.assertEqual([call.args[-1] for call in command.call_args_list], [
            f"{release.IMAGE}:{self.tag}{suffix}" for suffix in release.IMAGE_SUFFIXES
        ])
