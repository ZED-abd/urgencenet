"""Exécute les cellules Python du projet dans un seul processus local."""
import contextlib
import io
import json
import os
import shlex
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

from pyspark.serializers import UTF8Deserializer, read_int


@contextlib.contextmanager
def windows_gateway():
    # Le lanceur Windows standard réserve 128 Mio pour construire la seule commande Java.
    home = Path(os.environ["SPARK_HOME"])
    java = Path(os.environ["JAVA_HOME"]) / "bin/java.exe"
    args = [str(java), "-Xmx32m", "-XX:+UseSerialGC", "-cp", str(home / "jars/*"),
            "org.apache.spark.launcher.Main", "org.apache.spark.deploy.SparkSubmit",
            *shlex.split(os.environ["PYSPARK_SUBMIT_ARGS"])]
    scala_binary = next((home / "jars").glob("spark-core_*.jar")).name.split("_")[1].split("-")[0]
    launch_env = dict(os.environ, SPARK_SCALA_VERSION=scala_binary)
    launch_env.pop("SHELL", None)
    command = subprocess.check_output(args, text=True, env=launch_env).strip()
    with tempfile.TemporaryDirectory() as temp:
        info = Path(temp) / "gateway"
        child_env = dict(os.environ, _PYSPARK_DRIVER_CONN_INFO_PATH=str(info))
        with subprocess.Popen(command, env=child_env, stdin=subprocess.PIPE) as child:
            try:
                deadline = time.monotonic() + 40
                while not info.is_file() and child.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.1)
                if not info.is_file():
                    raise RuntimeError(f"Gateway indisponible, code Java {child.poll()}")
                with info.open("rb") as stream:
                    os.environ["PYSPARK_GATEWAY_PORT"] = str(read_int(stream))
                    os.environ["PYSPARK_GATEWAY_SECRET"] = UTF8Deserializer().loads(stream)
                yield
            finally:
                if child.poll() is None:
                    child.terminate()


def execute(path):
    notebook = json.loads(path.read_text(encoding="utf-8"))
    namespace = {"__name__": "__main__"}
    index = 0
    for cell in notebook["cells"]:
        if cell["cell_type"] != "code":
            continue
        index += 1
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            exec(compile("".join(cell["source"]), f"{path}:cellule-{index}", "exec"), namespace)
        printed = stdout.getvalue()
        print(printed, end="")
        cell["execution_count"] = index
        cell["outputs"] = [{"output_type": "stream", "name": "stdout",
                            "text": printed.splitlines(keepends=True)}] if printed else []
    path.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    with windows_gateway():
        try:
            execute(Path(sys.argv[1]))
        except Exception:
            traceback.print_exc()
            sys.exit(1)

