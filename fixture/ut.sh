#!/usr/bin/env bash
set -euo pipefail
here=$GITHUB_WORKSPACE/fixture
prod=$GITHUB_WORKSPACE/pinned/.github/workflows/gpu-ci
work=$RUNNER_TEMP/scala-fixture
mkdir -p "$work"
cp -R "$here/"* "$work/"
cd "$work"
mvn -B -ntp -pl tests org.apache.maven.plugins:maven-dependency-plugin:3.6.1:build-classpath -Dmdep.outputFile="$work/classpath" > classpath.log
mvn -B -ntp -N org.apache.maven.plugins:maven-dependency-plugin:3.6.1:get -Dartifact=org.scala-lang:scala-compiler:2.12.21 > compiler.log
m2=$HOME/.m2/repository/org/scala-lang
cp="$m2/scala-compiler/2.12.21/scala-compiler-2.12.21.jar:$m2/scala-reflect/2.12.21/scala-reflect-2.12.21.jar:$(cat classpath)"
mkdir -p tests/compiled
java -cp "$cp" scala.tools.nsc.Main -usejavacp -d tests/compiled Fixture.scala
javac --release 8 -d tests/compiled TestJava.java
run_in_image() { bash "$@"; }
nvidia-smi() { echo 'CPU fixture: GPU hardware query omitted'; }
export -f nvidia-smi
export CLASSIFIER=cuda12
SCALA=2.12
SPARK_SHIM=330
suite_csv=fixture.SelectedSuite
sed -n '/^run_selected_suites() {$/,/^}$/p' "$prod/run-group.sh" > selected.sh
source selected.sh
run_selected_suites
reports=tests/target/spark330/surefire-reports
test "$(find "$reports" -name 'TEST-*.xml' | wc -l)" -eq 1
python3 "$prod/check-reports.py" 2.12 330 ut2 fixture.SelectedSuite
mkdir -p "$RUNNER_TEMP/evidence/scala-selected" "$RUNNER_TEMP/evidence/scala-mixed"
cp "$reports"/TEST-*.xml "$RUNNER_TEMP/evidence/scala-selected/"
rm -rf -- "$reports"
mvn -B -ntp -o -pl tests test -Dsuites=fixture.SelectedSuite
set +e
python3 "$prod/check-reports.py" 2.12 330 ut2 fixture.SelectedSuite > gate-mixed.log 2>&1
status=$?
set -e
cat gate-mixed.log
test "$status" -eq 1
grep -F "unexpected=['fixture.TestJava']" gate-mixed.log
cp "$reports"/TEST-*.xml "$RUNNER_TEMP/evidence/scala-mixed/"
python3 - <<'PY'
import os
from pathlib import Path
from xml.etree import ElementTree as ET
e=Path(os.environ['RUNNER_TEMP'])/'evidence'
for folder,expected in [('scala-selected',['fixture.SelectedSuite']),('scala-mixed',['fixture.SelectedSuite','fixture.TestJava'])]:
    records=[t for x in (e/folder).glob('*.xml') for t in ET.parse(x).iter('testcase')]
    classes=sorted(t.get('classname') for t in records)
    assert classes==expected and all(all(t.find(k) is None for k in ('failure','error','skipped')) for t in records)
    print(folder, 'executed', classes)
PY
