"""Combine paired A/B evidence for the ten criteria in evaluation plan #32."""
import argparse
import csv
import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path


CRITERIA = {
    "input_completeness": "Data correctness",
    "processing_completeness": "Data correctness",
    "restart_idempotency": "Data correctness",
    "kpi_accuracy": "Data correctness",
    "end_to_end_latency": "Performance",
    "ingest_processing_throughput": "Performance",
    "cpu_ram_cost": "Performance",
    "eight_br_checklist": "Effectiveness",
    "four_user_scenarios": "Effectiveness",
    "page_response_time": "Effectiveness",
}
NAMES = {
    "input_completeness": "Input completeness",
    "processing_completeness": "Processing completeness",
    "restart_idempotency": "Restart/idempotency",
    "kpi_accuracy": "KPI accuracy",
    "end_to_end_latency": "End-to-end latency",
    "ingest_processing_throughput": "Ingest/processing throughput",
    "cpu_ram_cost": "CPU/RAM cost",
    "eight_br_checklist": "Eight-BR checklist",
    "four_user_scenarios": "Four user scenarios",
    "page_response_time": "Page response time",
}
REQUIRED = ("criterion", "solution", "run_id", "workload_machines", "scenario",
            "input_sha256", "metric", "evidence_path", "evidence_sha256")
DETAILS = ("category", "criterion", "solution", "run_id", "workload_machines", "scenario",
           "input_sha256", "status", "metric", "evidence_path", "reason")
SUMMARY = ("category", "criterion", "A", "B", "A_status", "B_status", "A_evidence",
           "B_evidence", "reason")


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_evidence(path, root):
    if not path.is_file():
        return []
    records = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        record = json.loads(line)
        if any(field not in record for field in REQUIRED):
            raise ValueError(f"{path}:{number}: missing required fields")
        if record["criterion"] not in CRITERIA or record["solution"] not in ("A", "B"):
            raise ValueError(f"{path}:{number}: unknown criterion or solution")
        if (not isinstance(record["run_id"], str) or not record["run_id"] or
                not isinstance(record["scenario"], str) or not record["scenario"] or
                type(record["workload_machines"]) is not int or
                record["workload_machines"] not in (12, 48, 120) or
                not isinstance(record["metric"], str) or not record["metric"]):
            raise ValueError(f"{path}:{number}: invalid identity or metric")
        if any(not isinstance(record[key], str) or not re.fullmatch(r"[0-9a-f]{64}", record[key])
               for key in ("input_sha256", "evidence_sha256")):
            raise ValueError(f"{path}:{number}: invalid SHA-256")
        relative = Path(record["evidence_path"])
        target = (root / relative).resolve()
        if relative.is_absolute() or not target.is_relative_to(root.resolve()) or not target.is_file():
            raise ValueError(f"{path}:{number}: evidence must be a file inside results")
        if file_hash(target) != record["evidence_sha256"]:
            raise ValueError(f"{path}:{number}: evidence hash mismatch")
        if record.get("status", "OBSERVED") not in ("OBSERVED", "FAIL", "BLOCKED"):
            raise ValueError(f"{path}:{number}: invalid status")
        if type(record.get("repetition", 1)) is not int or record.get("repetition", 1) < 1:
            raise ValueError(f"{path}:{number}: invalid repetition")
        records.append(record)
    return records


def make_tables(records, approved=False):
    groups = defaultdict(list)
    for record in records:
        key = (record["criterion"], record["workload_machines"], record["scenario"],
               record.get("repetition", 1))
        groups[key].append(record)
    paired = set()
    # A two-sided example is not sufficient for the three-repeat performance protocol.
    performance = {"end_to_end_latency", "ingest_processing_throughput", "cpu_ram_cost"}
    repetitions = defaultdict(set)
    for key, rows in groups.items():
        if len(rows) == 2 and {row["solution"] for row in rows} == {"A", "B"} and (
                rows[0]["input_sha256"] == rows[1]["input_sha256"]):
            repetitions[key[:3]].add(key[3])
    for rows in groups.values():
        a = [row for row in rows if row["solution"] == "A"]
        b = [row for row in rows if row["solution"] == "B"]
        key = (rows[0]["criterion"], rows[0]["workload_machines"], rows[0]["scenario"])
        complete_repeats = key[0] not in performance or {1, 2, 3} <= repetitions[key]
        if len(a) == len(b) == 1 and a[0]["input_sha256"] == b[0]["input_sha256"] and complete_repeats:
            paired.update(id(row) for row in rows)
    details = []
    for record in records:
        reason = record.get("reason", "")
        status = record.get("status", "OBSERVED")
        if id(record) not in paired:
            status, reason = "BLOCKED", "Missing paired A/B run with identical fixture SHA-256"
        elif not approved:
            status, reason = "BLOCKED", "Plan #32 targets pending approval"
        elif status == "OBSERVED":
            reason = reason or "Observed; target verdict not independently verified"
        details.append({"category": CRITERIA[record["criterion"]],
                        **{key: record[key] for key in ("criterion", "solution", "run_id",
                           "workload_machines", "scenario", "input_sha256", "metric", "evidence_path")},
                        "status": status, "reason": reason})
    summary = []
    for criterion, category in CRITERIA.items():
        sides = {}
        selected = [row for row in details if row["criterion"] == criterion]
        performance = criterion in ("end_to_end_latency", "ingest_processing_throughput", "cpu_ram_cost")
        for solution in ("A", "B"):
            rows = [row for row in selected if row["solution"] == solution]
            status = ("BLOCKED" if not rows or any(row["status"] == "BLOCKED" for row in rows)
                      else "FAIL" if any(row["status"] == "FAIL" for row in rows) else "OBSERVED")
            if performance and {row["workload_machines"] for row in rows} != {12, 48, 120}:
                status = "BLOCKED"
            sides[solution] = ("; ".join(f"{row['run_id']}: {row['metric']}" for row in rows) or "N/A",
                               status, "; ".join(row["evidence_path"] for row in rows) or "N/A")
        reasons = sorted({row["reason"] for row in selected if row["reason"]})
        if not selected:
            reasons.append("No raw evidence (#7/#18/#19/UI)")
        if not approved:
            reasons.append("Plan #32 targets pending approval")
        if performance and any(sides[side][1] == "BLOCKED" for side in ("A", "B")):
            reasons.append("Performance requires three paired runs at each of 12/48/120 machines")
        summary.append({"category": category, "criterion": NAMES[criterion],
                        "A": sides["A"][0], "B": sides["B"][0],
                        "A_status": sides["A"][1], "B_status": sides["B"][1],
                        "A_evidence": sides["A"][2], "B_evidence": sides["B"][2],
                        "reason": "; ".join(reasons)})
    return details, summary


def write_csv(path, columns, rows):
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def render_markdown(rows):
    columns = ("category", "criterion", "A", "B", "A_status", "B_status",
               "A_evidence", "B_evidence", "reason")
    result = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    for row in rows:
        result.append("| " + " | ".join(str(row[key]).replace("|", "\\|").replace("\n", " ")
                                         for key in columns) + " |")
    return "\n".join(result) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=Path("eval/results"))
    parser.add_argument("--approved-plan-sha", help="Team-approved merged commit of plan #32")
    args = parser.parse_args()
    if args.approved_plan_sha and not re.fullmatch(r"[0-9a-f]{7,40}", args.approved_plan_sha):
        parser.error("approved-plan-sha must be a hexadecimal Git commit ID")
    root = args.results.resolve()
    records = load_evidence(root / "evidence.jsonl", root)
    details, summary = make_tables(records, approved=bool(args.approved_plan_sha))
    root.mkdir(parents=True, exist_ok=True)
    write_csv(root / "ab_runs.csv", DETAILS, details)
    write_csv(root / "ab_comparison.csv", SUMMARY, summary)
    (root / "ab_comparison.md").write_text(
        "# A/B comparison against plan #32\n\n"
        f"Approved plan SHA: {args.approved_plan_sha or 'PENDING'}\n\n"
        "OBSERVED is not PASS. BLOCKED is not zero.\n\n" + render_markdown(summary), encoding="utf-8")
    print(f"Wrote {len(summary)} criteria and {len(details)} evidence rows to {root}")


if __name__ == "__main__":
    main()