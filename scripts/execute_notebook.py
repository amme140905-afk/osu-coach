#!/usr/bin/env python3
"""Execute the Spark results notebook in the current Python environment."""
from pathlib import Path
import argparse
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--evaluation", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    from osu_coach.config import load_config
    cfg = load_config(args.config)
    output = args.output.resolve()
    if output.exists():
        parser.error("Choose a new output notebook; existing evidence is retained")
    if output.is_relative_to(Path(cfg["paths"]["input"])):
        parser.error("Notebook output must be outside the original dataset")
    if not args.evaluation.is_file():
        parser.error("Evaluation manifest does not exist")
    import nbformat
    from nbclient import NotebookClient
    notebook = nbformat.read(ROOT / "notebooks/01_data_engine_results.ipynb", as_version=4)
    env = dict(os.environ)
    env["PATH"] = str(Path(sys.executable).parent) + os.pathsep + env.get("PATH", "")
    env["OSU_COACH_CONFIG"] = str(args.config.resolve())
    env["OSU_COACH_EVALUATION"] = str(args.evaluation.resolve())
    NotebookClient(notebook, timeout=180, kernel_name="python3",
                   resources={"metadata": {"path": str(ROOT)}}).execute(env=env)
    output.parent.mkdir(parents=True, exist_ok=True)
    nbformat.write(notebook, output)
    code_cells = [cell for cell in notebook.cells if cell.cell_type == "code"]
    print(json.dumps({"status": "PASS", "code_cells_executed": len(code_cells),
                      "output": str(output)}))


if __name__ == "__main__":
    main()
