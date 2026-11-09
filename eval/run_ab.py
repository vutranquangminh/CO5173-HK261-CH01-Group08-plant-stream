"""Run identical, operator-supplied measurement stages for isolated A and B.

No simulator/job names are guessed: configure the actual commands after #7,
#18 and #19 merge. Outputs are raw evidence, not correctness verdicts.
"""
import argparse
import json
import os
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from eval.compare_ab import file_hash


STAGES = ("reset", "replay", "measure", "correctness", "effectiveness")
ROOT = Path(__file__).resolve().parents[1]


def validate(config):
    if set(config) != {"fixture", "machines", "scenario", "repetition", "commands"}:
        raise ValueError("config requires fixture, machines, scenario, repetition, commands")
    if type(config["machines"]) is not int or config["machines"] not in (12, 48, 120):
        raise ValueError("machines must be 12, 48 or 120")
    if type(config["repetition"]) is not int or config["repetition"] not in (1, 2, 3):
        raise ValueError("repetition must be 1, 2 or 3")
    if not isinstance(config["scenario"], str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", config["scenario"]):
        raise ValueError("scenario must be a simple identifier")
    if not isinstance(config["fixture"], str) or not Path(config["fixture"]).is_file():
        raise ValueError("fixture must be an existing file")
    commands = config["commands"]
    if not isinstance(commands, dict) or set(commands) != set(STAGES):
        raise ValueError(f"commands must provide exactly {STAGES}")
    for stage, argv in commands.items():
        if (not isinstance(argv, list) or not argv or
                any(not isinstance(arg, str) or not arg for arg in argv)):
            raise ValueError(f"{stage} must be a nonempty argv list of strings")
    if not any("{keyspace}" in arg for arg in commands["reset"]):
        raise ValueError("reset must explicitly use {keyspace}")
    if not any("{fixture}" in arg for arg in commands["replay"]):
        raise ValueError("replay must explicitly use {fixture}")


def run(config, results):
    validate(config)
    fixture = Path(config["fixture"]).resolve()
    digest = file_hash(fixture)
    base = f"{config['scenario']}-{config['machines']}-r{config['repetition']}"
    if results.exists():
        raise FileExistsError(f"Refusing to overwrite raw results: {results}")
    results.mkdir(parents=True)
    (results / "suite_config.json").write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
    for solution, keyspace, mode in (("A", "plant", "stream"), ("B", "plant_b", "batch")):
        if file_hash(fixture) != digest:
            raise RuntimeError(f"fixture changed before solution {solution}; results invalid")
        run_id = f"{base}-{solution.lower()}"
        directory = results / run_id
        directory.mkdir()
        context = dict(solution=solution, keyspace=keyspace, run_mode=mode,
                       fixture=str(fixture), machines=config["machines"],
                       scenario=config["scenario"], repetition=config["repetition"],
                       run_id=run_id, results=str(directory))
        metadata = {"solution": solution, "keyspace": keyspace, "run_mode": mode,
                    "run_id": run_id, "input_sha256": digest, "stages": []}
        for stage in STAGES:
            # No shell, so user-provided values cannot be executed as shell code.
            argv = [argument.format_map(context) for argument in config["commands"][stage]]
            step = {"stage": stage, "argv": argv, "started_utc": datetime.now(timezone.utc).isoformat()}
            try:
                result = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True,
                                        env={**os.environ, "RUN_MODE": mode, "KEYSPACE": keyspace},
                                        check=False)
                step["returncode"] = result.returncode
                (directory / f"{stage}.stdout.txt").write_text(result.stdout, encoding="utf-8")
                (directory / f"{stage}.stderr.txt").write_text(result.stderr, encoding="utf-8")
            except OSError as exc:
                step["returncode"] = None
                step["error"] = str(exc)
            step["finished_utc"] = datetime.now(timezone.utc).isoformat()
            metadata["stages"].append(step)
            (directory / "suite_manifest.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
            if step["returncode"] != 0:
                raise RuntimeError(f"{run_id}: {stage} failed; evidence in {directory}")
            if file_hash(fixture) != digest:
                raise RuntimeError(f"fixture changed during {run_id}/{stage}; results invalid")
    return digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--results", type=Path, default=Path("eval/results/raw"))
    args = parser.parse_args()
    config = json.loads(args.config.read_text(encoding="utf-8"))
    validate(config)
    name = f"{config['scenario']}-{config['machines']}-r{config['repetition']}"
    digest = run(config, args.results / name)
    print(f"Paired suite completed; input SHA-256: {digest}")


if __name__ == "__main__":
    main()