"""Validate nonempty JaCoCo/test reports and print a CI coverage summary."""
import argparse
from decimal import Decimal
from pathlib import Path
import xml.etree.ElementTree as ET


def test_count(directory):
    reports = list(directory.glob("TEST-*.xml"))
    if not reports:
        raise ValueError(f"Missing test reports: {directory}")
    counts = {name: 0 for name in ("tests", "failures", "errors", "skipped")}
    for report in reports:
        suite = ET.parse(report).getroot()
        for name in counts:
            counts[name] += int(suite.get(name, "0"))
    if counts["tests"] == 0 or any(counts[name] for name in ("failures", "errors", "skipped")):
        raise ValueError(f"Test suite is empty, failed or skipped: {counts}")
    return counts["tests"]


def coverage(root, name, execution):
    data = root/"target"/execution
    if not data.is_file() or data.stat().st_size == 0:
        raise ValueError(f"Missing or empty agent data: {data}")
    directory = root/"target"/"site"/name
    if not (directory/"index.html").is_file():
        raise ValueError(f"Missing HTML coverage report: {directory}")
    report = ET.parse(directory/"jacoco.xml").getroot()
    ratios = {}
    for kind in ("LINE", "BRANCH"):
        counter = report.find(f"counter[@type='{kind}']")
        if counter is None:
            raise ValueError(f"Missing {kind} coverage counter: {name}")
        covered, missed = int(counter.get("covered")), int(counter.get("missed"))
        if covered == 0 or covered+missed == 0:
            raise ValueError(f"No executed {kind} coverage: {name}")
        ratios[kind] = Decimal(covered)/Decimal(covered+missed)
    return ratios


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--unit-only", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    unit_tests = test_count(root/"target"/"surefire-reports")
    reports = [("Unit", coverage(root, "jacoco-unit", "jacoco-unit.exec"))]
    print(f"Unit/API tests: {unit_tests}")
    if not args.unit_only:
        integration_tests = test_count(root/"target"/"failsafe-reports")
        print(f"Real Cassandra integration tests: {integration_tests}")
        reports.append(("Integration", coverage(root, "jacoco-integration", "jacoco-integration.exec")))
        reports.append(("Combined", coverage(root, "jacoco", "jacoco-combined.exec")))
        pom = ET.parse(root/"pom.xml").getroot()
        ns = {"m": "http://maven.apache.org/POM/4.0.0"}
        minimums = {"LINE": Decimal(pom.findtext("m:properties/m:jacoco.line.minimum", namespaces=ns)),
                    "BRANCH": Decimal(pom.findtext("m:properties/m:jacoco.branch.minimum", namespaces=ns))}
        for kind, minimum in minimums.items():
            combined = reports[-1][1][kind]
            if combined < max(values[kind] for _, values in reports[:-1]):
                raise ValueError(f"Combined coverage lost {kind} execution data")
            if combined < minimum:
                raise ValueError(f"Combined {kind} coverage {combined:.2%} is below {minimum:.2%}")
    print("\n| Scope | Lines | Branches |\n|---|---:|---:|")
    for name, ratios in reports:
        print(f"| {name} | {ratios['LINE']:.2%} | {ratios['BRANCH']:.2%} |")


if __name__ == "__main__":
    main()
