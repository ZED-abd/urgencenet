"""Exécute les cellules Python du projet dans un seul processus local."""
import contextlib
import io
import json
import sys
from pathlib import Path

path = Path(sys.argv[1])
notebook = json.loads(path.read_text(encoding="utf-8"))
namespace = {"__name__": "__main__"}
index = 0
for cell in notebook["cells"]:
    if cell["cell_type"] != "code":
        continue
    index += 1
    source = "".join(cell["source"])
    stdout = io.StringIO()
    with contextlib.redirect_stdout(stdout):
        exec(compile(source, f"{path}:cellule-{index}", "exec"), namespace)
    printed = stdout.getvalue()
    print(printed, end="")
    cell["execution_count"] = index
    cell["outputs"] = [{"output_type": "stream", "name": "stdout",
                        "text": printed.splitlines(keepends=True)}] if printed else []
path.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")

