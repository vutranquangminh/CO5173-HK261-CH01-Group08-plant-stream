"""Assert the real supply pipeline through the app's Nginx -> Spring API path."""
import argparse
import json
import time
from datetime import date, timedelta
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="http://127.0.0.1:8088")
    parser.add_argument("--day", default="2026-10-30")
    args = parser.parse_args()
    day = date.fromisoformat(args.day)
    results = []

    def get(path):
        started = time.perf_counter()
        with urlopen(args.base.rstrip("/")+path, timeout=30) as response:
            data = response.read().decode()
        results.append({"path": path, "status": 200, "elapsed_ms": (time.perf_counter()-started)*1000})
        return data

    for route in ["production", "maintenance", "quality", "supply"]:
        assert "<app-root" in get("/"+route), f"SPA route {route} missing"
    for solution in ["A", "B"]:
        def api(path, parameters):
            query = urlencode(dict(parameters, solution=solution), doseq=True)
            response = json.loads(get("/api/v1/"+path+"?"+query))
            assert response["meta"]["source"] == "cassandra", "real pipeline must not use mock"
            assert response["meta"]["solution"] == solution
            return response["data"]

        inventory = api("supply/inventory", {"materials": ["CAP", "BOTTLE", "LABEL"]})
        assert not inventory["missingMaterials"] and len(inventory["items"]) == 3
        assert all(r["qtyOnHand"] == 10000 and r["demandNext8h"] == 12000 for r in inventory["items"])
        alerts = api("supply/alerts", {"target": "CAP", "day": day.isoformat()})
        assert any(r["br"] == "BR7" and r["value"] == 2000 for r in alerts["items"])
        forecast = api("supply/forecast", {"material": "CAP", "fromDate": (day+timedelta(days=1)).isoformat(),
                                          "toDate": (day+timedelta(days=3)).isoformat()})
        assert not forecast["missingDates"] and len(forecast["items"]) == 3
        assert all(r["ma7Daily"] == 1100 and r["forecastQty"] == 1100
                   and r["reorderDate"] == (day+timedelta(days=5)).isoformat() for r in forecast["items"])
    try:
        get("/api/v1/supply/inventory?materials=CAP&solution=C")
    except HTTPError as error:
        assert error.code == 400
        results.append({"path": "invalid solution", "status": error.code})
    else:
        raise AssertionError("invalid solution was accepted")
    print(json.dumps({"scope": "four SPA route shells and real BR7/BR8 API data in A/B; no visual/canvas QA",
                      "passed": True, "checks": results}, indent=2))


if __name__ == "__main__":
    main()
