"""Start an isolated synthetic HTTP fixture, run functional/load probes, then remove its containers.

The real demo on 8088 and its data are untouched. JSON/Markdown/log evidence is
kept in data/api-checks/. With --keep-running the fixture stays on port 18088.
"""
import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18088)
    parser.add_argument("--backend-port", type=int, default=18081)
    parser.add_argument("--outage-port", type=int, default=18082)
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--concurrency", nargs="+", type=int, default=[1, 5, 10, 20])
    parser.add_argument("--keep-running", action="store_true")
    parser.add_argument("--no-build", action="store_true", help="Reuse already built images without contacting an image registry")
    parser.add_argument("--backend-image", help="Image built from this backend source; required when using --no-build")
    parser.add_argument("--frontend-image", help="Image built from this frontend source; required when using --no-build")
    parser.add_argument("--output-dir", type=Path, default=Path("data/api-checks/fixture"))
    args = parser.parse_args()
    if len({args.port, args.backend_port, args.outage_port}) != 3 or any(not 1024 <= p <= 65535 for p in [args.port, args.backend_port, args.outage_port]):
        parser.error("Use three different ports between 1024 and 65535")
    if args.requests < 1 or any(not 1 <= c <= 200 for c in args.concurrency):
        parser.error("requests must be positive; concurrency must be between 1 and 200")
    if args.no_build and not (args.backend_image and args.frontend_image):
        parser.error("--no-build requires both source-matched --backend-image and --frontend-image")
    root = Path(__file__).resolve().parents[1]
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, API_CHECK_PORT=str(args.port), API_CHECK_BACKEND_PORT=str(args.backend_port), API_CHECK_OUTAGE_PORT=str(args.outage_port))
    if args.backend_image:
        env["API_CHECK_BACKEND_IMAGE"] = args.backend_image
    if args.frontend_image:
        env["API_CHECK_FRONTEND_IMAGE"] = args.frontend_image
    compose = ["docker", "compose", "-p", "plant-stream-api-check", "-f", str(root / "tools/api_checks/compose.yml")]
    status = {"at": datetime.now(timezone.utc).isoformat(), "scenario": "synthetic API fixture, not BR1-BR6 computation", "passed": False,
              "backend_image": args.backend_image, "frontend_image": args.frontend_image, "built_images": not args.no_build}

    def docker(*arguments):
        with (output / "stack.log").open("a", encoding="utf-8") as log:
            subprocess.run([*compose, *arguments], cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)

    codes = []
    try:
        print("Starting isolated Cassandra and HTTP fixture; logs: " + str(output / "stack.log"), flush=True)
        docker("up", "-d", "--wait", "cassandra")
        docker("run", "--rm", "init")
        docker("up", "-d", *( ["--no-build", "--pull", "never"] if args.no_build else ["--build"] ), "--wait", "backend", "frontend", "outage")
        base = "http://127.0.0.1:" + str(args.port)
        checks = [
            [sys.executable, "tools/check_web_api.py", "--base", base, "--backend-base", "http://127.0.0.1:" + str(args.backend_port),
             "--outage-base", "http://127.0.0.1:" + str(args.outage_port), "--scenario", "api-fixture", "--output", str(output / "functional.json")],
            [sys.executable, "tools/load_web_api.py", "--base", base, "--scenario", "api-fixture", "--requests", str(args.requests),
             "--concurrency", *map(str, args.concurrency), "--output", str(output / "load.json")],
        ]
        for command in checks:
            codes.append(subprocess.run(command, cwd=root).returncode)
        status.update(passed=all(code == 0 for code in codes), base=base, exit_codes=codes)
    except subprocess.CalledProcessError as error:
        status["error"] = "Stack command failed: " + " ".join(error.cmd)
        print(status["error"], file=sys.stderr)
    finally:
        try:
            docker("logs", "--no-color", "backend", "outage", "frontend")
        except subprocess.CalledProcessError:
            status["log_capture_failed"] = True
        if not args.keep_running:
            try:
                docker("down", "--volumes")
            except subprocess.CalledProcessError:
                status.update(passed=False, cleanup_failed=True)
        (output / "summary.json").write_text(json.dumps(status, indent=2) + "\n", encoding="utf-8")
    print(("PASS" if status["passed"] else "FAIL") + ": " + str(output), flush=True)
    raise SystemExit(0 if status["passed"] else 1)


if __name__ == "__main__":
    main()
