"""Check release deployment policy, publication guards, and credential-safe logs."""

import base64
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.parse import quote

import capture
import pipeline
import release_pr
import signing

ROOT = Path(__file__).resolve().parents[2]


def protected_environment():
    return {"can_admins_bypass": False, "deployment_branch_policy": {
                "protected_branches": False, "custom_branch_policies": True},
            "protection_rules": [{"type": "required_reviewers", "prevent_self_review": True,
                                  "reviewers": [{"type": "Team", "reviewer": {"id": pipeline.APPROVAL_TEAM}}]}]}


def branch_policies():
    return {"total_count": 1, "branch_policies": [{"name": "main", "type": "branch"}]}


class PipelineTests(unittest.TestCase):
    def test_next_version_uses_numeric_stable_root_tags(self):
        for tags, expected in [
                ("v1.0.6\nshared/v1.0.99\nsdkv1/v1.2.0\nsdkv2/v1.3.0\nv1.1.0-rc.1\n", "v1.0.7"),
                ("v1.0.9\nv1.0.10\nv01.5.0\nv1.0.11+build\n", "v1.0.11"),
                ("v0.99.99\nv1.9.99\nv1.10.0\n", "v1.10.1"),
                ("v0.1.0\nv0.1.99\n", "v0.1.100")]:
            with self.subTest(tags=tags), patch.object(signing, "run", return_value=tags):
                self.assertEqual(pipeline.next_version(), expected)
        for tags in ("", "shared/v1.0.6\nv1.0.7-rc.1\nv01.0.6\n"):
            with self.subTest(tags=tags), patch.object(signing, "run", return_value=tags), \
                    self.assertRaisesRegex(signing.SigningError, "no stable root version"):
                pipeline.next_version()

    def test_selected_version_is_exported_and_reported_before_approval(self):
        for requested in ("", "v1.2.0", "v1.2.0-rc.1"):
            with self.subTest(requested=requested), tempfile.TemporaryDirectory() as temp:
                env_file, summary = Path(temp) / "env", Path(temp) / "summary"
                env = {"RELEASE_VERSION": requested,
                       "GITHUB_ENV": str(env_file), "GITHUB_STEP_SUMMARY": str(summary)}
                with patch.dict(os.environ, env, clear=True), \
                        patch.object(signing, "run", return_value="v1.0.99\n") as run, \
                        redirect_stdout(StringIO()):
                    pipeline.select_version()
                expected = requested or "v1.0.100"
                self.assertEqual(env_file.read_text(), f"RELEASE_VERSION={expected}\nRELEASE_RESUME_COMMIT=\n")
                self.assertIn(f"Selected release version: `{expected}`", summary.read_text())
                self.assertEqual(run.call_count, 0 if requested else 1)

    def test_rerun_restores_original_version_instead_of_next_patch(self):
        with tempfile.TemporaryDirectory() as temp:
            env_file = Path(temp) / "env"
            env = {"RELEASE_VERSION": "", "GITHUB_ENV": str(env_file),
                   "GITHUB_STEP_SUMMARY": str(Path(temp) / "summary")}
            with patch.dict(os.environ, env, clear=True), \
                    patch.object(pipeline, "published_run", return_value=("a" * 40, "v1.0.7")), \
                    patch.object(pipeline, "next_version") as next_version, redirect_stdout(StringIO()):
                pipeline.select_version()
                next_version.assert_not_called()
            self.assertIn("RELEASE_VERSION=v1.0.7\n", env_file.read_text())
            self.assertIn("RELEASE_RESUME_COMMIT=" + "a" * 40, env_file.read_text())

    def test_rerun_rejects_requested_version_conflict(self):
        with patch.dict(os.environ, {"RELEASE_VERSION": "v1.0.8"}, clear=True), \
                patch.object(pipeline, "published_run", return_value=("a" * 40, "v1.0.7")), \
                self.assertRaisesRegex(signing.SigningError, "Requested version conflicts"):
            pipeline.select_version()

    def test_checkpoint_discovery_requires_exact_run_marker(self):
        env = {"GITHUB_RUN_ID": "123", "GITHUB_WORKFLOW_REF": pipeline.REPOSITORY
               + "/.github/workflows/release.yml@refs/heads/main"}
        with patch.dict(os.environ, env, clear=True):
            with patch.object(signing, "run", side_effect=["a" * 40, "Release v1.0.7\n\nRelease-Run: 1234\n"]):
                self.assertIsNone(pipeline.published_run())
            with patch.object(signing, "run", side_effect=["a" * 40, "Release-Run: 123\n", "Release v1.0.7"]):
                self.assertEqual(pipeline.published_run(), ("a" * 40, "v1.0.7"))
            for outputs in (["a" * 40, "Release-Run: 123\n", "Unrelated subject"],
                            ["\n".join(("a" * 40, "b" * 40)), *["Release-Run: 123\n"] * 2, *["Release v1.0.7"] * 2]):
                with self.subTest(outputs=outputs), patch.object(signing, "run", side_effect=outputs), \
                        self.assertRaisesRegex(signing.SigningError, "Invalid or multiple publication checkpoints"):
                    pipeline.published_run()

    def test_invalid_selected_versions_are_not_exported(self):
        with tempfile.TemporaryDirectory() as temp:
            env_file = Path(temp) / "env"
            env = {"RELEASE_VERSION": "v1.0.7\nINJECTED=true",
                   "GITHUB_ENV": str(env_file), "GITHUB_STEP_SUMMARY": str(Path(temp) / "summary")}
            with patch.dict(os.environ, env, clear=True), \
                    patch.object(signing, "run") as run, \
                    self.assertRaises(signing.SigningError):
                pipeline.select_version()
            self.assertFalse(env_file.exists())
            run.assert_not_called()

    def test_dry_run_is_independent_of_credentialed_release_workflows(self):
        live = (ROOT / ".github/workflows/release.yml").read_text()
        dry = (ROOT / ".github/workflows/release-dry-run.yml").read_text()
        inputs = dry.split("    inputs:\n", 1)[1].split("\npermissions:", 1)[0]
        self.assertEqual([line.strip() for line in inputs.splitlines()
                          if line.startswith("      ") and not line.startswith("        ")],
                         ["release-version:"])
        for setting in ("        required: false\n", "        default: ''", "e.g. v1.1.0; leave empty for the next patch"):
            self.assertIn(setting, inputs)
        self.assertNotIn("release-version", live)
        self.assertNotIn("    uses: ./.github/workflows/", live)
        self.assertIn("      RELEASE_VERSION: v${{ needs.handoff.outputs.version }}", live)
        self.assertIn("      RELEASE_VERSION: ${{ inputs.release-version }}", dry)
        self.assertIn("  contents: write", live)
        self.assertIn("  contents: read", dry)
        for forbidden in ("secrets.", "environment:", "GH_TOKEN", "GITHUB_TOKEN", "contents: write",
                          "uses: ./.github/workflows/", "publish-release", "create-release-commits"):
            self.assertNotIn(forbidden, dry)
        self.assertIn("pipeline.py check-preview", dry)
        self.assertIn("pipeline.py preview", dry)
        self.assertIn("make build check test-unit test-integration", dry)
        self.assertNotIn("  workflow_call:", live)
        self.assertEqual({path.name for path in (ROOT / ".github/workflows").glob("release*.yml")},
                         {"release.yml", "release-pr.yml", "release-dry-run.yml"})
        for workflow in (live, dry):
            self.assertIn("  group: repository-release\n", workflow)
            self.assertIn("  cancel-in-progress: false\n", workflow)

    def test_version_validation_precedes_make_evaluation_and_api_access(self):
        for value in ["$(shell touch injected)", "v1.0.7\nv1.0.8", "v01.0.7", "v1.0.7-01",
                      "v1.0.7; touch injected", "v2.0.0", "v1.0.7+build"]:
            with self.subTest(value=value), patch.dict(os.environ, {"RELEASE_VERSION": value}), \
                    patch.object(signing, "run") as run, self.assertRaises(signing.SigningError):
                try:
                    pipeline.check_publication()
                finally:
                    run.assert_not_called()

    def test_preview_rejects_signing_credentials_before_running_commands(self):
        with patch.dict(os.environ, {"RELEASE_VERSION": "v1.0.7", "RELEASE_GPG_PASSPHRASE": "secret"}), \
                patch.object(signing, "run") as run, \
                self.assertRaisesRegex(signing.SigningError, "without signing credentials"):
            pipeline.preview()
        run.assert_not_called()

    def test_environment_requires_admin_and_ref_protections(self):
        pipeline.check_environment(protected_environment(), branch_policies())
        for field, value in [("can_admins_bypass", True),
                             ("deployment_branch_policy", None)]:
            env = protected_environment()
            env[field] = value
            with self.subTest(field=field), self.assertRaises(signing.SigningError):
                pipeline.check_environment(env, branch_policies())
        for policies in [{"total_count": 0, "branch_policies": []},
                         {"total_count": 1, "branch_policies": [{"name": "*", "type": "branch"}]},
                         {"total_count": 1, "branch_policies": [{"name": "main", "type": "tag"}]},
                         {"total_count": 2, "branch_policies": branch_policies()["branch_policies"]}]:
            with self.subTest(policies=policies), self.assertRaises(signing.SigningError):
                pipeline.check_environment(protected_environment(), policies)

    def test_environment_allows_sole_maintainer_self_review(self):
        environment = protected_environment()
        environment["protection_rules"][0].update(
            prevent_self_review=False, reviewers=[{"type": "User", "reviewer": {"id": 40304587}}])
        pipeline.check_environment(environment, branch_policies())
        environment["protection_rules"] = []
        pipeline.check_environment(environment, branch_policies())

    def test_environment_reports_all_settings_that_need_correction(self):
        environment = protected_environment()
        environment["can_admins_bypass"] = True
        with self.assertRaises(signing.SigningError) as failure:
            pipeline.check_environment(environment, {"total_count": 0, "branch_policies": []})
        message = str(failure.exception)
        self.assertIn("Disable administrator bypass", message)
        self.assertIn("Allow only the main branch", message)
        self.assertIn("https://github.com/" + pipeline.REPOSITORY + "/settings/environments", message)

    def test_remote_environment_command_needs_no_version_or_signing_credentials(self):
        for state in ("valid", "invalid", "environment-unavailable", "policies-unavailable"):
            environment = protected_environment()
            if state == "invalid":
                environment["can_admins_bypass"] = True
            def api(path):
                if path == "environments/release":
                    if state == "environment-unavailable":
                        raise signing.SigningError("API failed")
                    return environment
                self.assertEqual(path, "environments/release/deployment-branch-policies")
                if state == "policies-unavailable":
                    raise signing.SigningError("API failed")
                return branch_policies()
            output, errors = StringIO(), StringIO()
            with self.subTest(state=state), patch.dict(os.environ, {}, clear=True), \
                    patch("sys.argv", ["pipeline.py", "check-environment"]), \
                    patch.object(pipeline, "api", side_effect=api), patch.object(signing, "run") as run, \
                    redirect_stdout(output), redirect_stderr(errors):
                self.assertEqual(pipeline.main(), 0 if state == "valid" else 1)
                run.assert_not_called()
            if state == "valid":
                self.assertIn("Remote release approval configuration is valid", output.getvalue())
                self.assertEqual(errors.getvalue(), "")
            elif state == "invalid":
                self.assertIn("Disable administrator bypass", errors.getvalue())
            else:
                self.assertIn("Unable to read the remote release environment", errors.getvalue())
                self.assertIn("Actions read access", errors.getvalue())

    def test_publication_rejects_existing_tags_and_releases_but_allows_advanced_main(self):
        baseline = "a" * 40
        env = {"RELEASE_VERSION": "v1.0.7", "RELEASE_BASE_COMMIT": baseline, "GITHUB_SHA": baseline,
               "GITHUB_REPOSITORY": pipeline.REPOSITORY}
        for check in (pipeline.check_candidate, pipeline.check_publication):
            for failure in [None, "approval", "tags", "release", "api", "repository"]:
                def run(command):
                    if command[:2] == ["make", "release-check-version"]:
                        return ""
                    if command[:3] == ["git", "ls-remote", "--tags"]:
                        self.assertEqual(command[4:], ["refs/tags/" + prefix + "v1.0.7"
                                                       for prefix in ("", "shared/", "sdkv1/", "sdkv2/")])
                        return "existing remote tag" if failure == "tags" else ""
                    # Any query of main would fail here: it may have advanced.
                    self.fail("Unexpected command")

                def api(path, paginate=False):
                    if failure == "api":
                        raise signing.SigningError("API unavailable")
                    if path == "environments/release":
                        return {**protected_environment(), "can_admins_bypass": failure == "approval"}
                    if path.endswith("deployment-branch-policies"):
                        return branch_policies()
                    self.assertTrue(paginate)
                    # Include a match on a later page, including draft releases.
                    return [[], [{"tag_name": "v1.0.7", "draft": True}]] if failure == "release" else [[]]

                changes = {"GITHUB_REPOSITORY": "fork/repo"} if failure == "repository" else {}
                with self.subTest(check=check.__name__, failure=failure), \
                        patch.dict(os.environ, {**env, **changes}, clear=True), \
                        patch.object(signing, "run", side_effect=run), patch.object(pipeline, "api", side_effect=api):
                    if failure:
                        with self.assertRaises(signing.SigningError):
                            check()
                    else:
                        check()

    def test_preview_requires_current_main(self):
        baseline = "a" * 40
        for remote in (baseline, "b" * 40):
            with self.subTest(remote=remote), patch.dict(os.environ, {"GITHUB_SHA": baseline}, clear=True), \
                    patch.object(signing, "run", return_value=remote + "\trefs/heads/main\n"), \
                    patch.object(signing, "release_baseline", return_value=baseline):
                if remote == baseline:
                    pipeline.check_main()
                else:
                    with self.assertRaisesRegex(signing.SigningError, "Main changed since dispatch"):
                        pipeline.check_main()

    def test_note_publication_verifies_remote_tags_and_preserves_existing_release(self):
        for version, previous in (("v1.0.7", "v1.0.6"), ("v1.0.7-rc.1", None)):
            refs = {"refs/tags/" + prefix + version: str(index) * 40
                    for index, prefix in enumerate(("", "shared/", "sdkv1/", "sdkv2/"), 1)}
            published = {"tag_name": version, "draft": False, "name": version, "prerelease": False}
            for state in ("new", "existing", "wrong-tag", "draft", "wrong-title", "prerelease", "api-error"):
                commands = []
                def run(command):
                    commands.append(command)
                    if command[:2] == ["git", "rev-parse"]:
                        return refs[command[2]]
                    if command[:3] == ["git", "ls-remote", "--refs"]:
                        remote = dict(refs)
                        if state == "wrong-tag":
                            remote["refs/tags/" + version] = "f" * 40
                        return "\n".join(value + "\t" + ref for ref, value in remote.items())
                    self.assertEqual(command, ["gh", "release", "create", version, "--verify-tag",
                                               "--generate-notes", "--title", version,
                                               *(["--notes-start-tag", previous] if previous else [])])
                    return ""
                release = dict(published)
                if state == "draft":
                    release["draft"] = True
                if state == "prerelease":
                    release["prerelease"] = True
                if state == "wrong-title":
                    release["name"] = "unrelated release"
                with self.subTest(state=state), patch.dict(os.environ, {"RELEASE_VERSION": version}), \
                        patch.object(signing, "verify_release") as verify, \
                        patch.object(signing, "run", side_effect=run), \
                        patch.object(release_pr, "previous_tag", return_value=previous) as start, \
                        patch.object(pipeline, "api", return_value=[[]] if state == "new" else [[release]],
                                     side_effect=signing.SigningError("API unavailable") if state == "api-error" else None):
                    if state in ("wrong-tag", "draft", "wrong-title", "prerelease", "api-error"):
                        with self.assertRaises(signing.SigningError):
                            pipeline.publish_release()
                    else:
                        pipeline.publish_release()
                    verify.assert_called_once_with(version)
                    mutations = [command for command in commands if command[0] == "gh"]
                    self.assertEqual(len(mutations), int(state == "new"))
                    if state == "new":
                        start.assert_called_once_with(version[1:])

    def test_summary_reports_publication_outcome(self):
        for outcome, expected in [
                ("success", "Release published"),
                ("skipped", "publication skipped"),
                *((outcome, "publication incomplete or outcome unavailable")
                  for outcome in ("failure", "cancelled", "", None))]:
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as temp:
                summary = Path(temp) / "summary"
                env = {"RELEASE_VERSION": "v1.0.7",
                       "GITHUB_STEP_SUMMARY": str(summary)}
                if outcome is not None:
                    env["RELEASE_PUBLICATION_OUTCOME"] = outcome
                with patch.dict(os.environ, env, clear=True), patch.object(signing, "verify_release"), \
                        patch.object(signing, "release_baseline", return_value="baseline"), \
                        patch.object(signing, "run", return_value="head"):
                    pipeline.summary()
                text = summary.read_text()
                self.assertIn(expected, text)
                self.assertEqual("Release published" in text, outcome == "success")
                if outcome in ("failure", "cancelled"):
                    self.assertIn("Inspect remote refs and releases", text)

    def test_workflow_clean_checkout_check_fails_closed(self):
        workflow = (ROOT / ".github/workflows/release.yml").read_text()
        step = workflow.split("      - name: Verify prepared history with public key only\n", 1)[1]
        script = step.split("      - name:", 1)[0].split("        run: |\n", 1)[1]
        script = "\n".join(line[10:] for line in script.splitlines())
        script = script.split("bash -euo pipefail -c '\n", 1)[1].rsplit("'", 1)[0]
        # Stub only the surrounding commands; execute the actual workflow shell.
        commands = ("python3() { return 0; }; "
                    "git() { [ \"$*\" = 'status --porcelain' ] || return 99; "
                    "printf '%s' \"$STATUS_OUTPUT\"; return \"$STATUS_EXIT\"; };\n") + script
        for status, output, expected in [(17, "", 17), (0, " M file\n", 1), (0, "", 0)]:
            with self.subTest(status=status, output=output):
                result = subprocess.run(["bash", "-euo", "pipefail", "-c", commands],
                                        env={**os.environ, "RELEASE_VERSION": "v1.0.7",
                                             "RELEASE_BASE_COMMIT": "base", "RELEASE_TREE": "tree",
                                             "STATUS_EXIT": str(status), "STATUS_OUTPUT": output},
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, expected, result.stderr)

    @staticmethod
    def steps(job):
        return {block.split("\n", 1)[0]: block.split("\n", 1)[1] for block in job.split("      - name: ")[1:]}

    def test_release_workflow_scopes_signing_secrets_and_publishes_merged_prs(self):
        text = (ROOT / ".github/workflows/release.yml").read_text()
        self.assertIn("  push:\n    branches: [main]\n    paths: [scripts/release/version]\n", text)
        self.assertIn("    inputs:\n      pr:\n", text)
        self.assertNotIn("pull_request_target", text)
        handoff = text.split("\n  handoff:\n", 1)[1].split("\n  release:\n", 1)[0]
        release = text.split("\n  release:\n", 1)[1]
        self.assertIn("    permissions:\n      actions: read\n      contents: read\n      pull-requests: read\n", handoff)
        for forbidden in ("environment:", "secrets.", "needs:", ": write", "write-all"):
            self.assertNotIn(forbidden, handoff)
        header = release.split("    steps:\n", 1)[0]
        self.assertIn("    needs: handoff\n    if: needs.handoff.outputs.release == 'true'\n", header)
        for override in ("always(", "failure(", "cancelled(", "continue-on-error"):
            self.assertNotIn(override, header)
        self.assertIn("    environment: release\n", header)
        self.assertIn("    permissions:\n      contents: write\n      actions: read\n", header)
        self.assertIn("      GOTOOLCHAIN: local\n", header)
        for name, output in (("VERSION", "version"), ("BASE_COMMIT", "base"), ("TREE", "tree")):
            self.assertIn("      RELEASE_" + name + ": " + "v" * (output == "version") + "${{ needs.handoff.outputs." + output + " }}\n", header)
        for forbidden in ("actions/cache", "cache-dependency-path",
                          "make test-release-signing", "make build", "test-unit", "test-integration"):
            self.assertNotIn(forbidden, release)
        self.assertIn("          cache: false\n", release)
        self.assertEqual([line.strip().split("@", 1)[0] for line in release.splitlines() if "uses:" in line],
                         ["uses: actions/checkout", "uses: actions/download-artifact",
                          "uses: actions/setup-go", "uses: actions/upload-artifact"])
        steps = self.steps(release)
        for name, block in steps.items():
            self.assertEqual("secrets.GPG_" in block, name == "Prepare signed release", name)
            self.assertEqual("GH_TOKEN:" in block, name in (
                "Reverify the merged PR and its validation", "Validate pipeline and release target",
                "Publish verified release"), name)
        self.assertIn("          ref: ${{ github.sha }}\n", steps["Checkout release source"])
        self.assertIn("persist-credentials: false", steps["Checkout release source"])
        self.assertIn("if: env.RELEASE_RESUME_COMMIT == ''", steps["Prepare signed release"])
        self.assertNotIn("        if:", steps["Publish verified release"])
        self.assertIn("if: always()", steps["Upload sanitized release logs"])
        self.assertIn('release_pr.py verify-tags "${RELEASE_VERSION#v}" "$RELEASE_BASE_COMMIT" "$RELEASE_TREE"',
                      steps["Verify prepared history with public key only"])
        for name, label in [("Validate pipeline and release target", "target"),
                            ("Verify prepared history with public key only", "verify"),
                            ("Publish verified release", "publish"), ("Record release result", "summary")]:
            self.assertIn("scripts/release/capture.py " + label + " ", steps[name])
        order = ["Reverify the merged PR and its validation", "Start from the parent of the merged commit",
                 "Select release version", "Validate pipeline and release target", "Prepare signed release",
                 "Verify prepared history with public key only", "Publish verified release"]
        self.assertEqual([name for name in steps if name in order], order)

    def test_release_pr_validation_runs_every_check_without_credentials(self):
        text = (ROOT / ".github/workflows/release-pr.yml").read_text()
        self.assertIn("on:\n  pull_request:\n", text)
        for forbidden in ("environment:", "secrets.", "write", "continue-on-error", "pull_request_target"):
            self.assertNotIn(forbidden, text)
        candidate, checks = text.split("\n  checks:\n", 1)
        checks, gate = checks.split("\n  validation:\n", 1)
        self.assertIn("ref: ${{ github.event.pull_request.base.sha }}", candidate)
        self.assertIn("ref: ${{ needs.candidate.outputs.target }}", checks)
        self.assertIn("    name: Release PR validation\n    needs: [candidate, checks]\n", gate)
        steps = self.steps(checks)
        for name, command in [("Validate release target", "capture.py target python3 scripts/release/pipeline.py check-candidate"),
                              ("Require tidy modules", "capture.py prepare make check-go-mod"),
                              ("Test release tooling", "capture.py tool-tests make test-release-signing"),
                              ("Build, lint, and test", "capture.py validation make build check test-unit test-integration")]:
            self.assertIn(command, steps[name])
            self.assertNotIn("        if:", steps[name])
        for name, block in steps.items():
            self.assertEqual("GH_TOKEN:" in block, name == "Validate release target", name)
        self.assertIn("if: always()", steps["Upload sanitized validation logs"])


class CaptureTests(unittest.TestCase):
    def test_exited_leader_with_descendant_retaining_output(self):
        for escaped in (False, True):
            with self.subTest(escaped=escaped), tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                leader_pid = directory / "leader-pid"
                child_pid = directory / "child-pid"
                stopped = directory / "child-stopped"
                env = {**os.environ, "RELEASE_LOG_DIR": str(directory / "logs"),
                       "RELEASE_GPG_PASSPHRASE": "DO-NOT-DISCLOSE"}
                child = ("import os, pathlib, signal, time; "
                         "signal.signal(signal.SIGTERM, lambda *_: pathlib.Path(" + repr(str(stopped))
                         + ").touch()); os.write(1, os.environ['RELEASE_GPG_PASSPHRASE'].encode()); "
                         "pathlib.Path(" + repr(str(child_pid)) + ").write_text(str(os.getpid())); time.sleep(60)")
                leader = ("import os, pathlib, subprocess, sys, time; "
                          "pathlib.Path(" + repr(str(leader_pid)) + ").write_text(str(os.getpid())); "
                          "subprocess.Popen([sys.executable, '-c', " + repr(child)
                          + "], start_new_session=" + repr(escaped) + "); "
                          "ready=pathlib.Path(" + repr(str(child_pid)) + "); "
                          "exec('while not ready.exists(): time.sleep(0.01)'); "
                          "os.write(2, os.environ['RELEASE_GPG_PASSPHRASE'].encode()); sys.exit(7)")
                process = subprocess.Popen([sys.executable, str(ROOT / "scripts/release/capture.py"),
                                            "prepare", sys.executable, "-c", leader], env=env,
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                try:
                    stdout, stderr = process.communicate(timeout=15)
                    self.assertEqual(process.returncode, 7, stderr)
                    self.assertTrue(stopped.exists())
                    with self.assertRaises(ProcessLookupError):
                        os.kill(int(child_pid.read_text()), 0)
                    self.assertEqual(stdout, b"[REDACTED]")
                    self.assertEqual(stderr, b"[REDACTED]")
                    for stream in ("stdout", "stderr"):
                        self.assertEqual((directory / "logs" / ("prepare-" + stream + ".log")).read_bytes(),
                                         b"[REDACTED]")
                finally:
                    for pid_file in (leader_pid, child_pid):
                        if pid_file.exists():
                            try:
                                os.killpg(int(pid_file.read_text()), signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                    if process.poll() is None:
                        process.kill()
                    process.communicate(timeout=5)

    def test_redacts_encoded_and_split_secrets_from_both_complete_streams(self):
        secret = "test/$sensitive'\\value"
        env = {**os.environ, "RELEASE_GPG_PASSPHRASE": secret}
        values = [secret, base64.b64encode(secret.encode()).decode(), quote(secret, safe=""),
                  json.dumps(secret)[1:-1]]
        output = "\n".join(values)
        child = ("import os, sys; data=" + repr(output.encode()) + "; "
                 "os.write(1, data[:7]); os.write(1, data[7:]); os.write(2, data); sys.exit(7)")
        status, streams = capture.capture([sys.executable, "-c", child], env, capture.secret_forms(env))
        self.assertEqual(status, 7)
        for value in streams.values():
            for candidate in values:
                self.assertNotIn(candidate.encode(), value)
            self.assertIn(b"[REDACTED]", value)

    def test_overflow_discards_incomplete_streams_and_stops_child(self):
        with self.assertRaisesRegex(signing.SigningError, "memory limit"):
            capture.capture([sys.executable, "-c", "import os; os.write(1, b'secret' * 1000)"],
                            dict(os.environ), [b"secret"], limit=32)

    def test_failure_to_write_logs_preserves_nonzero_child_status(self):
        for status in [0, 7]:
            output = StringIO()
            with self.subTest(status=status), patch("sys.argv", ["capture.py", "prepare", "make", "release"]), \
                    patch.dict(os.environ, {"RELEASE_LOG_DIR": "/unused"}), \
                    patch.object(capture, "capture", return_value=(status, {"stdout": b"safe", "stderr": b""})), \
                    patch.object(capture, "write_logs", side_effect=OSError("DO-NOT-DISCLOSE")), \
                    redirect_stderr(output):
                self.assertEqual(capture.main(), status or 1)
            self.assertNotIn("DO-NOT-DISCLOSE", output.getvalue())

    def test_incomplete_output_preserves_failed_command_status(self):
        for status in (0, 7):
            with self.subTest(status=status), patch("sys.argv", ["capture.py", "verify", "command"]), \
                    patch.object(capture, "capture", side_effect=capture.CaptureError("Incomplete output discarded.", status)), \
                    patch.object(capture, "write_logs") as write, redirect_stderr(StringIO()):
                self.assertEqual(capture.main(), status or 1)
                write.assert_not_called()

    def test_only_sanitized_logs_written_with_private_permissions(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp) / "logs"
            capture.write_logs("prepare", {"stdout": b"sanitized", "stderr": b""}, directory)
            self.assertEqual((directory / "prepare-stdout.log").read_bytes(), b"sanitized")
            self.assertEqual((directory / "prepare-stdout.log").stat().st_mode & 0o777, 0o600)
            self.assertEqual(set(p.name for p in directory.iterdir()), {"prepare-stdout.log", "prepare-stderr.log"})
            for name in capture.LOG_NAMES - {"prepare"}:
                capture.write_logs(name, {"stdout": b"safe", "stderr": b"safe"}, directory)
                self.assertEqual((directory / (name + "-stderr.log")).read_bytes(), b"safe")
            for name in ("../outside", "unknown"):
                with self.assertRaises(signing.SigningError):
                    capture.write_logs(name, {}, directory)

    def test_cancellation_emits_no_raw_output_or_log_artifacts(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            marker = directory / "ready"
            env = {**os.environ, "RELEASE_LOG_DIR": str(directory / "logs"),
                   "PYTHONDONTWRITEBYTECODE": "1",
                   "RELEASE_GPG_PASSPHRASE": "DO-NOT-DISCLOSE"}
            child = ("import os, pathlib, time; os.write(1, os.environ['RELEASE_GPG_PASSPHRASE'].encode()); "
                     "pathlib.Path(" + repr(str(marker)) + ").touch(); time.sleep(60)")
            process = subprocess.Popen([sys.executable, str(ROOT / "scripts/release/capture.py"),
                                        "prepare", sys.executable, "-c", child], env=env,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                deadline = time.monotonic() + 10
                while not marker.exists() and process.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertTrue(marker.exists())
                process.send_signal(signal.SIGTERM)
                stdout, stderr = process.communicate(timeout=15)
                self.assertEqual(process.returncode, 143, stderr)
                self.assertNotIn(b"DO-NOT-DISCLOSE", stdout + stderr)
                self.assertFalse((directory / "logs").exists())
            finally:
                if process.poll() is None:
                    process.send_signal(signal.SIGTERM)
                    process.communicate(timeout=15)


if __name__ == "__main__":
    unittest.main()
