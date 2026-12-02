#!/usr/bin/env bash
# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
root=$GITHUB_WORKSPACE/pinned
work=${RUNNER_TEMP:?}/pytest-$FAULT
case ${1:?} in
  setup)
    mkdir -p "$work"/{.github/workflows/gpu-ci,src/main/java,spark/bin,spark/python/lib,integration_tests/src/main/python,integration_tests/target}
    cd "$work"
    cp "$root"/.github/workflows/gpu-ci/{it.sh,it.py} .github/workflows/gpu-ci/
    cp "$root"/.github/gpu-ci-suites.json .github/
    cp "$root"/.github/actions/maven-cache/settings.xml settings.xml
    printf 'Spark 3.3.0\n' > spark/RELEASE
    touch spark/python/lib/py4j-fixture-src.zip spark/bin/spark-submit
    chmod +x spark/bin/spark-submit
    printf '%s\n' '<project><modelVersion>4.0.0</modelVersion><groupId>fixture</groupId><artifactId>fault</artifactId><version>1</version><properties><maven.compiler.source>8</maven.compiler.source><maven.compiler.target>8</maven.compiler.target></properties></project>' > pom.xml
    printf 'class Fixture {}\n' > src/main/java/Fixture.java
    cat > integration_tests/src/main/python/parquet_test.py <<'PYTEST'
import os
import pytest

@pytest.mark.parametrize('value', [2, 3])
def test_parquet_decimal_scale_change_boundaries(value):
    assert not (value == 3 and os.environ["FAULT"] == "fail"), "intentional pytest failure"

def test_unselected_sentinel():
    raise AssertionError("unselected sentinel ran")
PYTEST
    cat > integration_tests/run_pyspark_from_build.sh <<'LAUNCH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$TESTS" >> launches
out=$PWD/integration_tests/target/run_dir-fault
mkdir -p "$out"
case "$TESTS" in 'parquet_test.py::test_parquet_decimal_scale_change_boundaries') ;; *) echo "Unexpected fallback: $TESTS" >&2; exit 77 ;; esac
"$RUNNER_TEMP/pytest-venv/bin/python" -m pytest -q "integration_tests/src/main/python/$TESTS" --junitxml="$out/TEST-pytest-fault.xml"
LAUNCH
    chmod +x integration_tests/run_pyspark_from_build.sh
    ;;
  run)
    cd "$work"
    export SPARK_HOME=$work/spark SCALA_BINARY_VER=2.12 IT_SHARD=2 SPARK_SHIM=330
    export MVN_SETTINGS=$work/settings.xml CLASSIFIER=cuda12 TARGETS_JSON='["parquet_test.py::test_parquet_decimal_scale_change_boundaries"]'
    bash .github/workflows/gpu-ci/it.sh 2>&1 | tee workload.log
    ;;
  verify)
    cd "$work"
    test "$(wc -l < launches)" -eq 1
    python3 - <<'CHECK'
import os
from pathlib import Path
from shutil import copyfile
from xml.etree import ElementTree as ET
reports = list(Path("target/gpu-it-junit/2.12-2").glob("*.xml"))
assert [p.name for p in reports] == ["targeted-1.xml"], reports
tests = ET.parse(reports[0]).findall(".//testcase")
assert [t.get("name") for t in tests] == ["test_parquet_decimal_scale_change_boundaries[2]", "test_parquet_decimal_scale_change_boundaries[3]"]
failures = [t for t in tests if t.find("failure") is not None]
expected = int(os.environ["FAULT"] == "fail")
assert len(failures) == expected
assert not expected or "intentional pytest failure" in failures[0].findtext("failure")
assert all(t.find("skipped") is None and t.find("error") is None for t in tests)
dest=Path(os.environ["RUNNER_TEMP"])/"evidence"/("pytest-"+os.environ["FAULT"]+".xml")
copyfile(reports[0], dest)
print(f"JUnit {dest.name}: {len(tests)} exact targeted cases, {len(failures)} failed, 0 skipped, 1 launch, 0 fallback")
CHECK
    ;;
  *) exit 2 ;;
esac
