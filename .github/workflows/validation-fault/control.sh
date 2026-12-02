#!/usr/bin/env bash
# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
root=${GITHUB_WORKSPACE:?}
work=${RUNNER_TEMP:?}/negative
case ${FAULT:?} in build|test) ;; *) exit 2 ;; esac

case ${1:?} in
  setup)
    pin=e3ad431fbe82ade9d750614b6d65230979bebf3e
    git -C "$root" diff --exit-code "$pin" HEAD -- .github/workflows/gpu-ci .github/gpu-ci-suites.json .github/workflows/databricks-ci
    mkdir -p "$work"/{.github/workflows/gpu-ci,src/main/java,spark/bin,spark/python/lib,integration_tests/src/main/python,integration_tests/target}
    cd "$work"
    cp "$root"/.github/workflows/gpu-ci/{it.sh,it.py} .github/workflows/gpu-ci/
    cp "$root"/.github/gpu-ci-suites.json .github/
    cp "$root"/.github/actions/maven-cache/settings.xml settings.xml
    printf 'Spark 3.3.0\n' > spark/RELEASE
    touch spark/python/lib/py4j-fixture-src.zip spark/bin/spark-submit
    chmod +x spark/bin/spark-submit
    printf '%s\n' '<project><modelVersion>4.0.0</modelVersion><groupId>fixture</groupId><artifactId>fault</artifactId><version>1</version><properties><maven.compiler.source>8</maven.compiler.source><maven.compiler.target>8</maven.compiler.target></properties></project>' > pom.xml
    if [[ $FAULT == build ]]; then
      printf 'class Fault { int x = UNDEFINED_FIXTURE_SYMBOL; }\n' > src/main/java/Fault.java
    else
      printf 'class Fault {}\n' > src/main/java/Fault.java
      python3 -m venv "$work/venv"
      "$work/venv/bin/python" -m pip -q install pytest==8.4.2
    fi
    printf 'def test_fault():\n    assert 1 == 2, "intentional pytest failure"\n' > integration_tests/src/main/python/parquet_test.py
    cat > integration_tests/run_pyspark_from_build.sh <<'LAUNCH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$TESTS" >> launches
out=$PWD/integration_tests/target/run_dir-fault
mkdir -p "$out"
case "$TESTS" in 'parquet_test.py::test_fault') ;; *) echo "Unexpected fallback: $TESTS" >&2; exit 77 ;; esac
"$PWD/venv/bin/python" -m pytest -q "integration_tests/src/main/python/$TESTS" --junitxml="$out/TEST-pytest-fault.xml"
LAUNCH
    chmod +x integration_tests/run_pyspark_from_build.sh
    ;;
  run)
    cd "$work"
    export SPARK_HOME=$work/spark SCALA_BINARY_VER=2.12 IT_SHARD=2 SPARK_SHIM=330
    export MVN_SETTINGS=$work/settings.xml CLASSIFIER=cuda12 TARGETS_JSON='["parquet_test.py::test_fault"]'
    bash .github/workflows/gpu-ci/it.sh 2>&1 | tee workload.log
    ;;
  verify)
    cd "$work"
    if [[ $FAULT == build ]]; then
      grep -F 'COMPILATION ERROR' workload.log
      grep -F 'UNDEFINED_FIXTURE_SYMBOL' workload.log
      test ! -e launches
      test ! -e target/gpu-it-junit
      echo 'Maven compilation failed; pytest never started and no fallback or JUnit was produced.'
    else
      grep -F 'intentional pytest failure' workload.log
      test "$(wc -l < launches)" -eq 1
      python3 - <<'PY'
from pathlib import Path
from xml.etree import ElementTree as ET
reports = list(Path("target/gpu-it-junit/2.12-2").glob("*.xml"))
assert len(reports) == 1 and reports[0].name == "targeted-1.xml", reports
cases = ET.parse(reports[0]).findall(".//testcase")
assert len(cases) == 1 and cases[0].get("name") == "test_fault" and cases[0].find("failure") is not None
print("One targeted assertion failed; failed JUnit staged, no full-shard retry.")
PY
    fi
    echo 'verified=true' >> "$GITHUB_OUTPUT"
    ;;
  *) exit 2 ;;
esac
