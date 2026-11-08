"""Concurrent read-only HTTP load with status AND payload checks; no extra packages.

This measures local HTTP reads through Nginx/Spring/Cassandra, not Kafka/Spark
ingestion capacity or browser page rendering. No requests are retried or hidden.
"""
import argparse
import concurrent.futures
import json
import time
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from pathlib import Path

from check_web_api import api_path, business_routes, envelope, fetch, percentile, require


def load(base, day, scenario, concurrency, requests):
    routes = []
    for solution in ["A", "B"]:
        for name, route, params in business_routes(day):
            if scenario == "supply-demo" and name == "BR6 trace":
                continue
            routes.append((name, solution, api_path(route, **params, solution=solution)))

    def send(index):
        name, solution, path = routes[index % len(routes)]
        response = fetch(base, path)
        result = {"route": name, "solution": solution, "status": response["status"], "elapsed_ms": response["elapsed_ms"]}
        try:
            require(response["status"] == 200, "HTTP " + str(response["status"]) + ": " + response.get("network_error", response["text"][:200]))
            data = envelope(response, solution)
            if name == "BR7 inventory":
                cap = next(r for r in data["items"] if r["material"] == "CAP")
                expected = 25000 if scenario == "api-fixture" and solution == "B" else 10000
                require(cap["qtyOnHand"] == expected and cap["demandNext8h"] == 12000, "inventory changed or A/B data mixed")
            elif name == "BR8 forecast":
                expected = 2200 if scenario == "api-fixture" and solution == "B" else 1100
                require(len(data["items"]) == 3 and all(r["ma7Daily"] == expected for r in data["items"]), "forecast changed or A/B data mixed")
            elif name == "BR1 OEE" and scenario == "api-fixture":
                require(data["items"][0]["oee"] == (.85 if solution == "A" else .42), "A/B OEE mixed")
            result["passed"] = True
        except (AssertionError, KeyError, TypeError, ValueError, IndexError, AttributeError, StopIteration) as error:
            result.update(passed=False, error=str(error), path=path)
        return result

    # Warm queries before measuring. Warm-up failures are reported, never counted as successes.
    warm = [send(i) for i in range(len(routes))]
    if any(not r["passed"] for r in warm):
        return {"concurrency": concurrency, "passed": False, "stage": "warmup", "failures": [r for r in warm if not r["passed"]]}
    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        results = list(pool.map(send, range(requests)))
    elapsed = time.perf_counter() - started
    timings = [r["elapsed_ms"] for r in results]
    by_route = defaultdict(list)
    for r in results:
        by_route[r["route"]].append(r["elapsed_ms"])
    failed = [r for r in results if not r["passed"]]
    return {"concurrency": concurrency, "requests": requests, "warmup_requests": len(warm), "duration_seconds": round(elapsed, 3),
            "requests_per_second": round(requests / elapsed, 2), "error_count": len(failed), "error_rate": len(failed) / requests,
            "p50_ms": round(percentile(timings, .50), 3), "p95_ms": round(percentile(timings, .95), 3),
            "p99_ms": round(percentile(timings, .99), 3), "max_ms": round(max(timings), 3),
            "http_statuses": dict(Counter(str(r["status"]) for r in results)), "passed": not failed,
            "endpoints": {route: {"requests": len(values), "p95_ms": round(percentile(values, .95), 3)} for route, values in by_route.items()},
            "failures": failed}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="http://127.0.0.1:8088")
    parser.add_argument("--day", type=date.fromisoformat, default=date(2026, 11, 8))
    parser.add_argument("--scenario", choices=["supply-demo", "api-fixture"], default="supply-demo")
    parser.add_argument("--concurrency", nargs="+", type=int, default=[1, 5, 10, 20])
    parser.add_argument("--requests", type=int, default=200, help="Measured requests per concurrency level, plus explicit warm-up")
    parser.add_argument("--max-p95-ms", type=float, help="Optional user-selected budget; no production SLA is assumed")
    parser.add_argument("--output", type=Path, default=Path("data/api-checks/load.json"))
    args = parser.parse_args()
    if args.requests < 1 or any(c < 1 or c > 200 for c in args.concurrency):
        parser.error("requests must be positive and concurrency must be between 1 and 200")
    if args.max_p95_ms is not None and args.max_p95_ms <= 0:
        parser.error("p95 budget must be positive")
    runs = []
    for workers in args.concurrency:
        result = load(args.base, args.day, args.scenario, workers, args.requests)
        if args.max_p95_ms is not None:
            result["latency_budget_met"] = result.get("p95_ms", float("inf")) <= args.max_p95_ms
            result["passed"] = result["passed"] and result["latency_budget_met"]
        runs.append(result)
        print(f"concurrency={workers}: {'PASS' if result['passed'] else 'FAIL'}; p95={result.get('p95_ms', 'N/A')}ms; errors={result.get('error_count', 'warmup failure')}", flush=True)
    report = {"scenario": args.scenario, "base": args.base, "day": str(args.day), "at": datetime.now(timezone.utc).isoformat(),
              "scope": "Closed-loop concurrent HTTP reads with no retry, JSON/provenance/value checks; excludes ingestion and browser rendering.",
              "max_p95_ms": args.max_p95_ms, "passed": all(r["passed"] for r in runs), "runs": runs}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    lines = ["# HTTP load results", "", report["scope"], "", "| Concurrency | Requests | Errors | RPS | p50 ms | p95 ms | p99 ms | Result |", "|---|---|---|---|---|---|---|---|"]
    for r in runs:
        lines.append("| " + " | ".join(str(r.get(k, "N/A")) for k in ["concurrency", "requests", "error_count", "requests_per_second", "p50_ms", "p95_ms", "p99_ms"]) + " | " + ("PASS" if r["passed"] else "FAIL") + " |")
    args.output.with_suffix(".md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("Report: " + str(args.output))
    raise SystemExit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
