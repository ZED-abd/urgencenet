#!/bin/sh
set -eu

run_dir=$(mktemp -d)
trap 'rm -f "$run_dir/graphx-analysis.jar"; find "$run_dir" -type f -name "*.class" -delete; rmdir "$run_dir"' EXIT
root=${1:-s3a://lake/gold/graph_analysis}
iterations=${2:-20}
spark_home=${SPARK_HOME:-/opt/spark}

java -Xmx512m -cp "$spark_home/jars/*" scala.tools.nsc.Main -usejavacp -d "$run_dir" /projet/scripts/GraphXAnalysis.scala
python3 - "$run_dir" <<'PY'
from pathlib import Path
import sys
from zipfile import ZipFile

root = Path(sys.argv[1])
with ZipFile(root / 'graphx-analysis.jar', 'w') as archive:
    for path in sorted(root.glob('*.class')):
        archive.write(path, path.name)
PY

"$spark_home/bin/spark-submit" \
  --master spark://spark-master:7077 --driver-memory 768m --executor-memory 512m --total-executor-cores 2 \
  --conf spark.executor.cores=1 --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.jars.ivy=/ivy --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file:///spark-events \
  --conf spark.jars.ivySettings=/projet/scripts/ivysettings.xml \
  --exclude-packages com.amazonaws:aws-java-sdk-bundle \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-s3:1.12.262,com.amazonaws:aws-java-sdk-sts:1.12.262,com.amazonaws:aws-java-sdk-dynamodb:1.12.262 \
  --class GraphXAnalysis "$run_dir/graphx-analysis.jar" "$root" "$iterations"
