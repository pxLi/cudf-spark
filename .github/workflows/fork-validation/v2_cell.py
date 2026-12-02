# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Fork-only pilot of the real v2 cell. No cloud operation in offline or preflight."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
REVIEWED = Path(os.environ["GITHUB_WORKSPACE"]).resolve() / "reviewed"
BASE, HEAD, MERGE = (os.environ[k] for k in ("BASE_SHA", "REVIEWED_HEAD", "MERGE_SHA"))
if (not all(re.fullmatch("[0-9a-f]{40}", pin) for pin in (BASE, HEAD, MERGE))
        or subprocess.check_output(["git", "-C", str(REVIEWED), "rev-parse", "HEAD"], text=True).strip() != HEAD):
    raise ValueError("Missing or mismatched pinned controller checkout")
sys.path.insert(0, str(REVIEWED / ".github/workflows/databricks-ci"))
import attempts
import workload

REPO = "pxLi/cudf-spark"
REF = "refs/heads/validation/gpu-ci-17162-20261127"
WORKFLOW = ".github/workflows/fork-v2-validation.yml"
SOURCE = {
    "revision": MERGE,
    "submodules": {
        "thirdparty/parquet-testing": "d79a0101d90dfa3bbb10337626f57a3e8c4b5363",
        "thirdparty/spark-rapids-common": "5b570402a63ce8feeb97494c9998076a1908c0ae",
    },
}

LOCAL_CACHE = """set -eu
DBFS_CACHE_DIR=$(mktemp -d)
export DBFS_CACHE_DIR
archive=/dbfs/cached_jars/%s
if [[ -f $archive ]]; then cp "$archive" "$DBFS_CACHE_DIR/"; fi
"""

TEST = LOCAL_CACHE % "spark-3.5.0-bin-hadoop3-scala2.13.tgz" + """
export TESTS=range_test.py::test_simple_range TEST_PARALLEL=0
bash "$(dirname "$0")/test.sh" "$@"
/usr/bin/python3 -I "$(dirname "$0")/check-case.py" /home/ubuntu/spark-rapids/scala2.13/integration_tests/target
"""
CHECK_CASE = """import sys
from pathlib import Path
from xml.etree.ElementTree import parse
cases = []
for report in Path(sys.argv[1]).glob("run_dir*/TEST-pytest-*.xml"):
    if report.is_symlink() or not report.is_file() or report.stat().st_size > 64 * 1024 * 1024:
        sys.exit("Invalid fork pytest report")
    for case in parse(report).getroot().iter("testcase"):
        cases.append((case.get("classname", "").split(".")[-1], case.get("name"),
                      any(case.find(k) is not None for k in ("skipped", "error", "failure"))))
if cases != [("range_test", "test_simple_range", False)]:
    sys.exit("Expected exactly one passing range_test::test_simple_range")
print("Confirmed one passing range_test.py::test_simple_range")
"""

BUILD = LOCAL_CACHE % "apache-maven-3.8.1-bin.tar.gz" + """
/usr/bin/python3 -I - <<'PY'
import hashlib, os, pwd
from pathlib import Path
jar = Path(pwd.getpwuid(os.geteuid()).pw_dir) / ".m2/repository" / %r
if not jar.is_file() or jar.is_symlink() or hashlib.sha256(jar.read_bytes()).hexdigest() != %r:
    raise SystemExit("Product Maven repository did not receive the verified fork plugin")
PY
exec bash "$(dirname "$0")/build.sh" "$@"
"""


def gate():
    """Require the protected fork merge to contain exactly the reviewed control tree."""
    sha = os.environ.get("FORK_DB_V2_SHA", "")
    delivery = os.environ.get("GITHUB_SHA", "")
    if (not all(re.fullmatch(r"[a-f0-9]{40}", s) for s in (sha, delivery))
            or os.environ.get("GITHUB_WORKFLOW_SHA") != delivery or os.environ.get("GITHUB_REPOSITORY") != REPO
            or os.environ.get("GITHUB_REF") != REF or os.environ.get("GITHUB_EVENT_NAME") != "push"
            or os.environ.get("GITHUB_WORKFLOW_REF") != f"{REPO}/{WORKFLOW}@{REF}"
            or os.environ.get("GITHUB_RUN_ATTEMPT") != "1"):
        raise ValueError("Expected the first attempt of the protected fork validation push")
    git = ["git", "--no-replace-objects", "-C", str(ROOT)]
    commit, tree, *parents = subprocess.check_output([*git, "show", "-s", "--format=%H %T %P", "HEAD"],
                                                      text=True).split()
    if commit != delivery or len(parents) != 2 or parents[1] != sha:
        raise ValueError("Fork delivery must be a merge of the pinned control PR head")
    reviewed_tree = subprocess.check_output([*git, "rev-parse", sha + "^{tree}"], text=True).strip()
    if tree != reviewed_tree:
        raise ValueError("Fork merge changed the reviewed control tree")


def project_checkout(candidate):
    lineage = subprocess.check_output(["git", "--no-replace-objects", "-C", str(candidate), "show", "-s",
                                       "--format=%H %P", "HEAD"], text=True).split()
    if lineage != [MERGE, BASE, HEAD]:
        raise ValueError("Candidate is not the reviewed test merge with the expected ordered parents")
    Cell.source_manifest(candidate, MERGE)


def live_pr():
    # This preflight step has only the workflow's read-only GitHub token.
    pr = json.loads(subprocess.check_output(["gh", "api", "--method", "GET", "repos/NVIDIA/cudf-spark/pulls/17162"],
                                            timeout=20))
    if (pr["number"] != 17162 or pr["id"] != 5505730976 or pr["state"] != "open"
            or pr["base"]["repo"]["full_name"] != "NVIDIA/cudf-spark" or pr["base"]["ref"] != "main"
            or not re.fullmatch(r"[0-9a-f]{40}", pr["base"].get("sha") or "")
            or (pr["head"]["sha"], pr["merge_commit_sha"]) != (HEAD, MERGE)
            or pr["mergeable"] is not True):
        raise ValueError("Canonical PR #17162 has moved or is not ready; review and repin before allocation")
    refs = {"refs/heads/main": BASE, "refs/pull/17162/head": HEAD, "refs/pull/17162/merge": MERGE}
    # The PR base field can lag; use the actual target ref and the locally verified merge parents.
    lines = subprocess.check_output(["git", "ls-remote", "--refs", "https://github.com/NVIDIA/cudf-spark.git", *refs],
                                    text=True, timeout=30, env=workload.CLEAN_ENV)
    if {ref: sha for sha, ref in (line.split() for line in lines.splitlines())} != refs:
        raise ValueError("Canonical source refs have moved; refusing to allocate a cluster")


def wrap_phase(files, phase, wrapper):
    # The real driver stages build.sh/test.sh from the selected Git blobs. Do not replace them.
    guard = f"""import sys
from pathlib import Path
work = Path(__file__).parent
if len(sys.argv) != 4 or sys.argv[2:] != ["bash", str(work / "{phase}.sh")]:
    raise SystemExit("Unexpected product capture invocation")
sys.argv[3] = str(work / "fork-{phase}.sh")
"""
    return {**files, "capture.py": guard + files["capture.py"], f"fork-{phase}.sh": wrapper}


class Cell:
    attempt_env = staticmethod(workload.attempt_env)
    creator_name = staticmethod(workload.creator_name)
    cleanup_env = staticmethod(workload.cleanup_env)

    @staticmethod
    def source_manifest(candidate, sha):
        result = workload.source_manifest(candidate, sha)
        if result != SOURCE:
            raise ValueError("Fixed project revision or pinned submodule mismatch")
        return result

    @staticmethod
    def run_workload(phase, env, cluster_id, directory, source):
        if source != SOURCE:
            raise ValueError("Workload did not receive the reviewed source manifest")
        if phase == "test":
            original = workload.driver_payload

            def bounded_test(plan, files):
                if plan["phase"] != "test" or plan["mode"] != "CI_PART1":
                    raise ValueError("Fork case only covers CI_PART1")
                return original(plan, wrap_phase({**files, "check-case.py": CHECK_CASE}, "test", TEST))

            with patch.object(workload, "driver_payload", bounded_test):
                return workload.run_workload(phase, env, cluster_id, directory, source)
        if phase != "build":
            raise ValueError("Unexpected workload phase")
        digest = env.get("DB_MAVEN_SEED_SHA256", "")
        if not re.fullmatch("[0-9a-f]{64}", digest) or env["DATABRICKS_CLUSTER_ID"] != cluster_id:
            raise ValueError("Missing fork seed or cluster identity")
        helper = (workload.DB / "maven_seed_v2.py").read_text()
        settings = (workload.DB / "maven-settings.xml").read_text()
        payload = (Path(__file__).with_name("v2_seed_probe.py").read_text() + "\nimport json\nseed = {'__name__':'seed'}\n"
                   + f"exec({helper!r}, seed)\nprint(json.dumps(prove(seed['restore'], {digest!r}, {settings!r})))\n")
        call = workload.workspace_api(env["DATABRICKS_HOST"], env["DATABRICKS_TOKEN"])
        with workload.command_context(call, cluster_id) as query:
            report, _ = workload.run_driver(query, payload, hashlib.sha256(payload.encode()).hexdigest(),
                                            (workload.HERE / "console_filter.py").read_text(),
                                            deadline_seconds=420, label="fork Maven release seed")
        artifact = report.pop("artifact", "")
        if not isinstance(artifact, str) or not re.fullmatch("[0-9a-f]{64}", artifact) or report != {
                      "ok": True, "plugin": "org.apache.maven.plugins:maven-clean-plugin:3.2.0:clean",
                      "cold": "miss", "seeded": "offline-clean", "private": "absent"}:
            raise ValueError("Fresh-driver offline Maven seed proof missing")
        print("Maven clean 3.2.0: empty repository missed; fork seed executed offline, no JNI/private/SNAPSHOT.", flush=True)
        original = workload.driver_payload

        def bounded_build(plan, files):
            if plan.get("seed") != digest or files.get("maven_seed_v2.py") != helper:
                raise ValueError("Expected the normal product Maven seed restore")
            isolated = "/dbfs/cached_jars/cudf-spark-ci/fork-validation/maven-releases-v1.tar"
            jar = "org/apache/maven/plugins/maven-clean-plugin/3.2.0/maven-clean-plugin-3.2.0.jar"
            files = {**files, "maven_seed_v2.py": f"import sys\nsys.argv.extend(['--archive', {isolated!r}])\n" + helper}
            return original(plan, wrap_phase(files, "build", BUILD % (jar, artifact)))

        with patch.object(workload, "driver_payload", bounded_build):
            return workload.run_workload(phase, env, cluster_id, directory, source)


def run(operation, candidate):
    node = "g4dn.4xlarge"
    # The fork allows one sandbox identity. Resolve it from the same authenticated workspace, never PR input.
    host = os.environ["DATABRICKS_HOST"]
    call = workload.workspace_api(host, os.environ["DATABRICKS_AWS2_TOKEN"])
    me = call("GET", "/api/2.0/preview/scim/v2/Me", attributes="userName")
    if not isinstance(me.get("userName"), str) or not me["userName"].strip():
        raise ValueError("Sandbox workspace did not confirm the current identity")
    profile = dict(host=host, creator_user_name=me["userName"], driver=node, worker=node)
    os.environ["DATABRICKS_PROFILES_JSON"] = json.dumps({"aws2": profile})
    args = argparse.Namespace(operation=operation, runtime="17.3", mode="CI_PART1", reduced=False,
                              candidate=candidate, merge_sha=SOURCE["revision"],
                              state_dir=Path(os.environ["RUNNER_TEMP"]) / "fork-v2-cell")
    attempts.run_row(args, Cell, repository=REPO, workflow=WORKFLOW, profiles=("aws2",), attempts_per_profile=1)
    if operation == "cleanup" and not (args.state_dir / "cleanup-complete").is_file():
        raise ValueError("Missing cleanup confirmation for the fork cell")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("offline", "preflight", "run", "cleanup"))
    op = parser.parse_args().operation
    candidate = Path(os.environ["GITHUB_WORKSPACE"]).resolve() / "candidate"
    gate()
    if op == "offline":
        project_checkout(candidate)
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from v2_fixture import exercise
        exercise(candidate)
        return
    if op == "preflight":
        project_checkout(candidate)
        live_pr()
        if attempts.discover(candidate, SOURCE["revision"]).get("17.3") != "4.0.0":
            raise ValueError("Pilot requires the pinned DBR 17.3 / Spark 4.0.0 profile")
        return
    if op == "run":
        if not re.fullmatch("[0-9a-f]{64}", os.environ.get("DB_MAVEN_SEED_SHA256", "")):
            raise ValueError("No digest from the same-job fork seed publisher; no allocation")
        project_checkout(candidate)

    def interrupted(sig, _frame):
        raise attempts.Failure(f"Interrupted by signal {sig}; no replacement")

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, interrupted)
    run(op, candidate)
    print("Fork pilot: " + ("exact-owned termination and cleanup confirmed" if op == "cleanup"
                            else "fixed-source build and targeted test passed"))


if __name__ == "__main__":
    main()
