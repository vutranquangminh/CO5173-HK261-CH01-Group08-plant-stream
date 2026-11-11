"""Live HTTP probes adapted from thien/app-xx/smoke_api.py; standard library only.

api-fixture validates synthetic stored rows in tools/api_checks/compose.yml.
supply-demo validates the actual Java BR7/BR8 demo and reports other routes' rows.
Neither scenario certifies upstream BR1-BR6 computations or browser rendering.
"""
import argparse
import json
import math
import re
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin
from urllib.request import Request, urlopen


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def api_path(path, **query):
    return "/api/v1/" + path + ("?" + urlencode(query, doseq=True) if query else "")


def fetch(base, path, method="GET", headers=None, timeout=20):
    started = time.perf_counter()
    try:
        try:
            response = urlopen(Request(base.rstrip("/") + path, method=method, headers=headers or {}), timeout=timeout)
        except HTTPError as error:
            response = error
        with response:
            raw = response.read()
            result = {"status": response.status, "headers": {k.lower(): v for k, v in response.headers.items()},
                      "text": raw.decode("utf-8", errors="replace"), "bytes": len(raw)}
        try:
            result["body"] = json.loads(result["text"])
        except ValueError:
            result["body"] = None
    except (URLError, TimeoutError, OSError, HTTPException) as error:
        result = {"status": 0, "headers": {}, "text": "", "body": None, "bytes": 0, "network_error": str(error)}
    result["elapsed_ms"] = (time.perf_counter() - started) * 1000
    return result


def envelope(response, solution):
    body = response["body"]
    require(isinstance(body, dict), "API did not return a JSON object")
    require("application/json" in response["headers"].get("content-type", ""), "API content type is not JSON")
    require(body.get("code") == "SUCCESS", "expected SUCCESS envelope")
    require(body.get("meta", {}).get("solution") == solution, "wrong solution/keyspace")
    require(body.get("meta", {}).get("source") == "cassandra", "API unexpectedly used mock data")
    require(body.get("meta", {}).get("plantTimezone") == "Asia/Ho_Chi_Minh", "wrong plant timezone")
    datetime.fromisoformat(body["timestamp"].replace("Z", "+00:00"))
    return body["data"]


def percentile(values, fraction):
    if not values:
        return None
    values = sorted(values)
    position = (len(values) - 1) * fraction
    lower = math.floor(position)
    return values[lower] + (values[math.ceil(position)] - values[lower]) * (position - lower)


def business_routes(day, batch="API-CHECK-BATCH"):
    first, last = day + timedelta(days=1), day + timedelta(days=3)
    return [
        ("BR1 OEE", "production/lines/L1/oee", {"day": day}),
        ("BR2 alerts", "production/alerts", {"target": "L1-CAPPER", "day": day}),
        ("BR3 health", "maintenance/machines/L1-CAPPER/health", {"day": day}),
        ("BR4 repair", "maintenance/repair-plans", {"day": day}),
        ("BR5 rates", "quality/defect-rates", {"line": "L1", "day": day}),
        ("BR5 bottles", "quality/defective-bottles", {"line": "L1", "day": day}),
        ("BR5 alerts", "quality/alerts", {"target": "L1", "day": day}),
        ("BR6 trace", "quality/batches/" + batch + "/trace", {}),
        ("BR7 inventory", "supply/inventory", {"materials": ["CAP", "BOTTLE", "LABEL"]}),
        ("BR7 alerts", "supply/alerts", {"target": "CAP", "day": day}),
        ("BR8 forecast", "supply/forecast", {"material": "CAP", "fromDate": first, "toDate": last}),
    ]


class Probe:
    def __init__(self, base):
        self.base = base
        self.results = []

    def check(self, name, path, expected=200, validate=None, method="GET", base=None, headers=None):
        response = fetch(base or self.base, path, method, headers)
        result = {"name": name, "base": base or self.base, "method": method, "path": path,
                  "expected_status": expected, "status": response["status"], "elapsed_ms": round(response["elapsed_ms"], 3)}
        try:
            require(response["status"] == expected,
                    f"HTTP {response['status']}, expected {expected}; {response.get('network_error', response['text'][:400])}")
            if validate:
                validate(response)
            result["passed"] = True
        except (AssertionError, KeyError, TypeError, ValueError, IndexError, AttributeError) as error:
            result.update(passed=False, error=str(error), response_sample=response["text"][:1500])
        self.results.append(result)
        return response if result["passed"] else None


def run_checks(base, day, scenario, backend_base=None, outage_base=None):
    probe = Probe(base)
    fixture = scenario == "api-fixture"
    fixture_rows = []
    if not probe.check("Nginx health", "/healthz", validate=lambda r: require(r["text"].strip() == "ok", "invalid proxy health")):
        return probe, fixture_rows
    for section in ["production", "maintenance", "quality", "supply"]:
        page = probe.check("SPA /" + section, "/" + section,
                           validate=lambda r: require("<app-root" in r["text"], "Angular shell absent"))
        if page and section == "supply":
            assets = re.findall(r'(?:src|href)="([^"?#]+\.(?:js|css))"', page["text"])
            for asset in dict.fromkeys(assets):
                path = urljoin("/", asset)
                probe.check("Static asset " + path, path, validate=lambda r: require(
                    r["bytes"] > 0 and "<app-root" not in r["text"], "asset returned SPA HTML or empty content"))
    if backend_base:
        probe.check("Spring health", "/actuator/health", base=backend_base,
                    validate=lambda r: require(r["body"] == {"status": "UP"}, "backend not UP"))
        probe.check("Production OpenAPI is disabled", "/v3/api-docs", base=backend_base, expected=404)

    for solution in ["A", "B"]:
        for name, route, parameters in business_routes(day):
            expected = 404 if not fixture and name == "BR6 trace" else 200

            def validate(response, name=name, solution=solution):
                data = envelope(response, solution)
                count = len(data["items"]) if "items" in data else 1
                fixture_rows.append({"route": name, "solution": solution, "rows": count,
                                     "origin": "synthetic stored-result fixture" if fixture else "Java supply demo; other BRs may be empty"})
                if fixture:
                    require(count > 0, name + " has no fixture data")
                    expected_values = {"A": {"oee": .85, "health": 72, "stock": 10000, "mean": 1100, "defects": 2, "lot": "LOT-A"},
                                       "B": {"oee": .42, "health": 41, "stock": 25000, "mean": 2200, "defects": 4, "lot": "LOT-B"}}[solution]
                    if name == "BR1 OEE":
                        require(data["items"][0]["oee"] == expected_values["oee"], "A/B OEE contamination")
                        require(data["items"][0]["availability"] is None, "unknown metric converted to zero")
                    if name == "BR3 health":
                        require(data["items"][0]["health"] == expected_values["health"], "A/B health contamination")
                    if name == "BR4 repair":
                        require(data["planTs"] == "2026-11-07T18:00:00Z", "wrong repair-plan version")
                        require([r["rank"] for r in data["items"]] == [1, 2], "repair versions mixed or ranks out of order")
                    if name == "BR5 rates":
                        require(data["items"][0]["defectsByType"] == {"MISSING_CAP": expected_values["defects"]}, "defect map mismatch")
                    if name == "BR6 trace":
                        require(data["lots"] == {"CAP": expected_values["lot"]}, "A/B trace/lot contamination")
                        require(data["endTs"] is None, "open-batch end time invented")
                if name == "BR7 inventory":
                    require(not data["missingMaterials"] and len(data["items"]) == 3, "materials missing")
                    by_material = {r["material"]: r for r in data["items"]}
                    stock = expected_values["stock"] if fixture else 10000
                    require(by_material["CAP"]["qtyOnHand"] == stock and by_material["CAP"]["demandNext8h"] == 12000, "wrong supply values")
                    if fixture:
                        require(by_material["LABEL"]["qtyOnHand"] is None, "unknown stock converted to zero")
                if name == "BR7 alerts" and not fixture:
                    require(any(r["br"] == "BR7" and r["value"] == 2000 for r in data["items"]), "shortage 2000 absent")
                if name == "BR8 forecast":
                    mean = expected_values["mean"] if fixture else 1100
                    require(not data["missingDates"] and len(data["items"]) == 3, "forecast dates missing")
                    require(all(r["forecastQty"] == mean and r["ma7Daily"] == mean and
                                r["reorderDate"] == (day + timedelta(days=5)).isoformat() for r in data["items"]), "forecast/reorder mismatch")

            if expected == 404:
                validate = lambda r: require(r["body"].get("code") == "NOT_FOUND", "unknown trace did not return NOT_FOUND")
            probe.check(name + " / " + solution, api_path(route, **parameters, solution=solution), expected, validate)

        def data_check(route, name, validate, **params):
            return probe.check(name + " / " + solution, api_path(route, **params, solution=solution),
                               validate=lambda r: validate(envelope(r, solution)))

        data_check("supply/inventory", "Missing material and preserved request order",
                   lambda d: require(d["missingMaterials"] == ["UNKNOWN"] and [r["material"] for r in d["items"]] == ["LABEL", "CAP"], "missing material or order incorrect"),
                   materials=["LABEL", "UNKNOWN", "CAP"])
        data_check("supply/inventory", "Quoted ID is a bound value",
                   lambda d: require(d["items"] == [] and d["missingMaterials"] == ["CAP' OR 1=1"], "quoted input did not remain an ID"),
                   materials=["CAP' OR 1=1"])
        data_check("supply/forecast", "No invented forecast for absent material",
                   lambda d: require(d["items"] == [] and len(d["missingDates"]) == 3, "absent forecast not marked missing"),
                   material="UNKNOWN", fromDate=day + timedelta(days=1), toDate=day + timedelta(days=3))
        probe.check("Missing trace / " + solution, api_path("quality/batches/UNKNOWN/trace", solution=solution), 404,
                    lambda r: require(r["body"].get("code") == "NOT_FOUND" and r["body"].get("data") is None, "bad 404 envelope"))
        if fixture:
            data_check("supply/alerts", "Alert clustering and truncation",
                       lambda d: require(len(d["items"]) == 1 and d["hasMore"] and d["items"][0]["kind"] == "MATERIAL_SHORTAGE", "alert limit or clustering incorrect"), target="CAP", day=day, limit=1)
            data_check("production/lines/L1/oee", "OEE newest-first and hasMore",
                       lambda d: require(len(d["items"]) == 1 and d["hasMore"] and d["items"][0]["minuteTs"] == "2026-11-07T17:02:00Z", "OEE limit/order incorrect"), day=day, limit=1)
            data_check("production/lines/L1/oee", "Half-open range in UTC matches plant day",
                       lambda d: require([r["minuteTs"] for r in d["items"]] == ["2026-11-07T17:01:00Z", "2026-11-07T17:00:00Z"], "range boundaries incorrect"),
                       day=day, **{"from": "2026-11-07T17:00:00Z", "to": "2026-11-07T17:02:00Z"})
            data_check("maintenance/repair-plans", "Exact old repair version",
                       lambda d: require(len(d["items"]) == 1 and d["items"][0]["machineId"] == "L1-MIXER", "old repair plan mixed with current"), day=day, planTs="2026-11-07T17:00:00Z")
            data_check("supply/forecast", "Null forecast and missing dates preserved",
                       lambda d: require(len(d["items"]) == 1 and d["items"][0]["forecastQty"] is None and len(d["missingDates"]) == 2, "unknown forecast converted to zero or missing rows invented"),
                       material="LABEL", fromDate=day + timedelta(days=1), toDate=day + timedelta(days=3))

    bad = [
        ("Missing day", "production/lines/L1/oee", {}),
        ("Invalid date", "production/lines/L1/oee", {"day": "2026-02-30"}),
        ("Unknown line", "production/lines/L9/oee", {"day": day}),
        ("Unknown machine", "maintenance/machines/L1-UNKNOWN/health", {"day": day}),
        ("Limit zero", "production/lines/L1/oee", {"day": day, "limit": 0}),
        ("Limit over cap", "production/lines/L1/oee", {"day": day, "limit": 501}),
        ("Limit not integer", "production/lines/L1/oee", {"day": day, "limit": "abc"}),
        ("Invalid solution", "supply/inventory", {"materials": "CAP", "solution": "C"}),
        ("No arbitrary keyspace", "supply/inventory", {"materials": "CAP", "solution": "plant"}),
        ("Missing materials", "supply/inventory", {}),
        ("Empty materials", "supply/inventory", {"materials": ""}),
        ("Duplicate materials", "supply/inventory", {"materials": ["CAP", "CAP"]}),
        ("More than 20 materials", "supply/inventory", {"materials": ["M" + str(i) for i in range(21)]}),
        ("Padded material", "supply/inventory", {"materials": " CAP "}),
        ("Overlength ID", "supply/inventory", {"materials": "X" * 129}),
        ("Missing forecast dates", "supply/forecast", {"material": "CAP"}),
        ("Forecast reverse dates", "supply/forecast", {"material": "CAP", "fromDate": day + timedelta(days=2), "toDate": day}),
        ("Forecast over three days", "supply/forecast", {"material": "CAP", "fromDate": day, "toDate": day + timedelta(days=3)}),
        ("Only from boundary", "supply/alerts", {"target": "CAP", "day": day, "from": str(day) + "T00:00:00+07:00"}),
        ("Equal range boundaries", "supply/alerts", {"target": "CAP", "day": day, "from": str(day) + "T00:00:00+07:00", "to": str(day) + "T00:00:00+07:00"}),
        ("Range lacks offset", "supply/alerts", {"target": "CAP", "day": day, "from": str(day) + "T00:00:00", "to": str(day) + "T01:00:00"}),
        ("Range outside plant day", "supply/alerts", {"target": "CAP", "day": day, "from": str(day - timedelta(days=1)) + "T23:59:59+07:00", "to": str(day) + "T01:00:00+07:00"}),
    ]
    for name, route, params in bad:
        probe.check(name, api_path(route, **params), 400, lambda r: require(
            r["body"].get("code") == "INVALID_REQUEST" and r["body"].get("data") is None, "invalid input not returned as INVALID_REQUEST"))
    inventory_path = api_path("supply/inventory", materials="CAP")
    for method in ["POST", "PUT", "PATCH", "DELETE"]:
        probe.check("Unsupported " + method, inventory_path, 405, method=method,
                    validate=lambda r: require("GET" in r["headers"].get("allow", ""), "405 omitted Allow: GET"))
    probe.check("HEAD has no response body", inventory_path, method="HEAD",
                validate=lambda r: require(r["bytes"] == 0, "HEAD returned a body"))
    probe.check("Unsupported response media type", inventory_path, 406, headers={"Accept": "text/plain"})
    probe.check("Unknown API route", "/api/v1/does-not-exist", 404)
    if outage_base:
        probe.check("Outage instance process is healthy", "/actuator/health", base=outage_base,
                    validate=lambda r: require(r["body"] == {"status": "UP"}, "outage instance not running"))
        probe.check("Real source outage returns 503 without mock fallback", inventory_path, 503, base=outage_base,
                    validate=lambda r: require(r["body"].get("code") == "DATA_SOURCE_UNAVAILABLE" and r["body"].get("data") is None
                                               and not any(s in r["text"] for s in ["127.0.0.1", "Exception", "com.datastax", '"source":"mock"']), "outage response leaked internals or invented data"))
    return probe, fixture_rows


def save_report(path, report):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    lines = ["# Live web API checks", "", "Scenario: " + report["scenario"], "", report["scope"], "",
             f"Passed: {report['passed']} — {report['passed_count']}/{len(report['checks'])} checks", "",
             "| Check | Expected / actual HTTP | ms | Result |", "|---|---|---|---|"]
    for item in report["checks"]:
        lines.append(f"| {item['name']} | {item['expected_status']} / {item['status']} | {item['elapsed_ms']:.1f} | {'PASS' if item['passed'] else 'FAIL'} |")
    for item in report["checks"]:
        if not item["passed"]:
            lines.extend(["", "## " + item["name"], "", item["method"] + " " + item["path"], "", item["error"]])
    path.with_suffix(".md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="http://127.0.0.1:8088")
    parser.add_argument("--backend-base")
    parser.add_argument("--outage-base")
    parser.add_argument("--scenario", choices=["supply-demo", "api-fixture"], default="supply-demo")
    parser.add_argument("--day", type=date.fromisoformat, default=date(2026, 11, 8))
    parser.add_argument("--output", type=Path, default=Path("data/api-checks/functional.json"))
    args = parser.parse_args()
    if args.scenario == "api-fixture" and args.day != date(2026, 11, 8):
        parser.error("api-fixture has a fixed date: 2026-11-08")
    probe, rows = run_checks(args.base, args.day, args.scenario, args.backend_base, args.outage_base)
    report = {"scenario": args.scenario, "base": args.base, "day": str(args.day), "at": datetime.now(timezone.utc).isoformat(),
              "scope": "Live HTTP through Nginx and Spring to real Cassandra. api-fixture uses synthetic stored results; supply-demo uses Java BR7/BR8 outputs. No browser/BR1-BR6 computation certification.",
              "passed": bool(probe.results) and all(r["passed"] for r in probe.results),
              "passed_count": sum(r["passed"] for r in probe.results), "checks": probe.results, "observed_rows": rows}
    save_report(args.output, report)
    print(f"{'PASS' if report['passed'] else 'FAIL'}: {report['passed_count']}/{len(probe.results)} HTTP checks; {args.output}")
    for item in probe.results:
        if not item["passed"]:
            print("FAIL: " + item["name"] + ": " + item["error"])
    raise SystemExit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
