"""
test_api.py  --  Sub-objective 2, step 3.3: API testing (scripted API client)
=============================================================================
Sends every request the project uses to the Prefect REST API, checks the
HTTP status code (and a simple property of the response body), and
writes a request/response report for the documentation.

The same requests are in postman/Telco_Churn_Prefect_API.postman_collection.json
for testing in Postman. Use this script and Postman together: Postman for
the screenshots, this script for a repeatable check.

Positive tests (expect 200 OK):
    flow by name, deployment by name, flow-run count, recent flow runs,
    one flow run, task runs, logs, artifacts
Negative tests (expect an error status):
    unknown flow name          -> 404 Not Found
    unknown flow-run id        -> 404 Not Found
    malformed filter body      -> 422 Unprocessable Entity
    invalid API key (Cloud)    -> 401 Unauthorized   (skipped on a local server)

Run:
    python api/test_api.py
Writes:
    output/api_test_report.md
Exit code 1 if any test fails.
"""

import json
import os
from datetime import datetime, timezone

from config import PROJECT_ROOT
from prefect_api import PrefectAPI

REPORT_PATH = os.path.join(PROJECT_ROOT, "output", "api_test_report.md")
STATUS_TEXT = {200: "OK", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found", 422: "Unprocessable Entity"}
EXPECTED_INTERVAL = float(os.getenv("SCHEDULE_INTERVAL_SECONDS", "120"))


class Tester:
    def __init__(self):
        self.api = PrefectAPI()
        self.results = []
        self.context = {}

    def check(self, name, method, path, expected_status, body=None, validate=None, headers=None, skip_reason=None):
        """Send one request and record PASS / FAIL / SKIP."""
        if skip_reason:
            self.results.append({"name": name, "method": method, "path": path, "expected": expected_status,
                                 "status": None, "ms": None, "result": "SKIP", "note": skip_reason, "call": None})
            return None
        try:
            payload = self.api.request(method, path, body, expected=None, headers=headers)
            call = self.api.history[-1]
        except Exception as exc:  # connection error, timeout ...
            self.results.append({"name": name, "method": method, "path": path, "expected": expected_status,
                                 "status": None, "ms": None, "result": "FAIL", "note": str(exc), "call": None})
            return None

        ok, note = call.status == expected_status, ""
        if ok and validate:
            try:
                note = validate(payload) or ""
            except Exception as err:  # failed assertion, or a missing key in the response
                ok, note = False, f"body check failed: {type(err).__name__}: {err}"
        self.results.append({"name": name, "method": method, "path": path, "expected": expected_status,
                             "status": call.status, "ms": call.elapsed_ms, "result": "PASS" if ok else "FAIL",
                             "note": note, "call": call})
        return payload

    # --- test cases -------------------------------------------------------------
    def run(self):
        s = self.api.settings
        ctx = self.context

        def flow_ok(p):
            assert p["name"] == s.flow_name, f"name is {p['name']}"
            ctx["flow_id"] = p["id"]
            return f"flow id {p['id']}"

        self.check("Get flow by name", "GET", f"/flows/name/{s.flow_name}", 200, validate=flow_ok)
        if "flow_id" not in ctx:
            return  # nothing else can be tested without the flow

        def deployment_ok(p):
            interval = p["schedules"][0]["schedule"].get("interval")
            assert interval == EXPECTED_INTERVAL, f"interval is {interval}, expected {EXPECTED_INTERVAL}"
            return f"status {p.get('status')}, every {interval:.0f}s, paused={p.get('paused')}"

        self.check("Get deployment by name", "GET", f"/deployments/name/{s.flow_name}/{s.deployment_name}", 200,
                   validate=deployment_ok)

        flow_filter = {"flows": {"id": {"any_": [ctx["flow_id"]]}}}

        def count_ok(p):
            assert isinstance(p, int) and p >= 1, f"count is {p}"
            return f"{p} flow runs"

        self.check("Count flow runs", "POST", "/flow_runs/count", 200, body=flow_filter, validate=count_ok)

        def runs_ok(p):
            assert isinstance(p, list) and p, "no completed flow runs yet"
            assert all(r["state_type"] == "COMPLETED" for r in p), "filter returned a run that is not COMPLETED"
            ctx["flow_run_id"] = p[0]["id"]
            return f"{len(p)} runs, latest '{p[0]['name']}' is {p[0]['state_name']}"

        # The run-level tests below need a run that finished all 12 tasks and
        # published its artifacts, so ask for COMPLETED runs only.
        self.check("List recent completed flow runs", "POST", "/flow_runs/filter", 200, validate=runs_ok, body={
            **flow_filter, "flow_runs": {"state": {"type": {"any_": ["COMPLETED"]}}},
            "sort": "START_TIME_DESC", "limit": 5,
        })
        if "flow_run_id" not in ctx:
            return
        run_id = ctx["flow_run_id"]

        def run_ok(p):
            assert p["id"] == run_id
            return f"state {p['state_name']}, {p.get('total_run_time', 0):.2f}s"

        self.check("Get flow run by id", "GET", f"/flow_runs/{run_id}", 200, validate=run_ok)

        def tasks_ok(p):
            names = [t["name"] for t in p]
            assert any(n.startswith("1-data-ingestion") for n in names), "data-ingestion task missing"
            states = {t["state_name"] for t in p}
            return f"{len(p)} task runs, states {sorted(states)}"

        self.check("List task runs of a flow run", "POST", "/task_runs/filter", 200, validate=tasks_ok, body={
            "task_runs": {"flow_run_id": {"any_": [run_id]}}, "sort": "EXPECTED_START_TIME_ASC", "limit": 50,
        })

        def logs_ok(p):
            assert p, "no log lines"
            return f"{len(p)} log lines from {len({line['name'] for line in p})} loggers"

        self.check("Get logs of a flow run", "POST", "/logs/filter", 200, validate=logs_ok, body={
            "logs": {"flow_run_id": {"any_": [run_id]}}, "sort": "TIMESTAMP_ASC", "limit": 200,
        })

        def artifacts_ok(p):
            keys = [a["key"] for a in p]
            assert "telco-churn-run-summary" in keys, f"keys are {keys}"
            return f"artifacts: {', '.join(keys)}"

        self.check("List artifacts of a flow run", "POST", "/artifacts/filter", 200, validate=artifacts_ok, body={
            "artifacts": {"flow_run_id": {"any_": [run_id]}}, "sort": "CREATED_DESC", "limit": 20,
        })

        # --- negative tests ---------------------------------------------------------
        self.check("[negative] Unknown flow name", "GET", "/flows/name/flow-that-does-not-exist", 404)
        self.check("[negative] Unknown flow-run id", "GET", "/flow_runs/00000000-0000-0000-0000-000000000000", 404)
        self.check("[negative] Malformed filter body", "POST", "/flow_runs/filter", 422, body={"limit": "not-a-number"})
        self.check("[negative] Invalid API key", "GET", f"/flows/name/{s.flow_name}", 401,
                   headers={"Authorization": "Bearer invalid-key", "Content-Type": "application/json"},
                   skip_reason=None if s.is_cloud else "local Prefect server has no authentication")

    # --- output ----------------------------------------------------------------------
    def print_summary(self):
        print(f"Prefect API: {self.api.settings.describe()}\n")
        print(f"{'#':>2}  {'Result':<6} {'Expected':>8} {'Got':>4} {'ms':>7}  {'Request':<60} Test / note")
        for i, r in enumerate(self.results, 1):
            got = r["status"] if r["status"] is not None else "-"
            ms = r["ms"] if r["ms"] is not None else "-"
            print(f"{i:>2}  {r['result']:<6} {r['expected']:>8} {got:>4} {ms:>7}  {r['method'] + ' ' + r['path']:<60.60} "
                  f"{r['name']}{' -- ' + r['note'] if r['note'] else ''}")
        counts = {k: sum(r["result"] == k for r in self.results) for k in ("PASS", "FAIL", "SKIP")}
        print(f"\n{counts['PASS']} passed, {counts['FAIL']} failed, {counts['SKIP']} skipped")
        return counts

    def write_report(self, counts):
        os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
        s = self.api.settings
        lines = [
            "# Prefect REST API - test report",
            "",
            f"- Run at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}",
            f"- API base URL: `{s.api_url}` ({'Prefect Cloud' if s.is_cloud else 'self-hosted Prefect server'})",
            f"- Result: **{counts['PASS']} passed, {counts['FAIL']} failed, {counts['SKIP']} skipped**",
            "",
            "| # | Test | Request | Expected | Got | Time (ms) | Result |",
            "|---|---|---|---|---|---|---|",
        ]
        for i, r in enumerate(self.results, 1):
            got = f"{r['status']} {STATUS_TEXT.get(r['status'], '')}" if r["status"] else "-"
            lines.append(f"| {i} | {r['name']} | `{r['method']} {r['path']}` | {r['expected']} "
                         f"{STATUS_TEXT.get(r['expected'], '')} | {got} | {r['ms'] or '-'} | {r['result']} |")

        lines += ["", "## Request / response samples", ""]
        for i, r in enumerate(self.results, 1):
            call = r["call"]
            lines += [f"### {i}. {r['name']}", "", f"**Request:** `{r['method']} {{base_url}}{r['path']}`", ""]
            if call is None:
                lines += [f"_Not sent: {r['note']}_", ""]
                continue
            if call.request_body is not None:
                lines += ["Request body:", "```json", json.dumps(call.request_body, indent=2), "```", ""]
            lines += [f"**Response:** HTTP {call.status} {STATUS_TEXT.get(call.status, '')} in {call.elapsed_ms} ms"
                      + (f" - {r['note']}" if r["note"] else ""), "", "```json", excerpt(call.response_body), "```", ""]

        with open(REPORT_PATH, "w") as handle:
            handle.write("\n".join(lines))
        print(f"Report written to {REPORT_PATH}")


def excerpt(body, max_lines: int = 30) -> str:
    """Pretty JSON, shortened: lists keep their first item, long text is cut."""
    if isinstance(body, list):
        shown = body[:1]
        text = json.dumps(shown, indent=2, default=str)
        if len(body) > 1:
            text += f"\n... ({len(body) - 1} more items)"
    else:
        text = json.dumps(body, indent=2, default=str)
    lines = text.splitlines()
    if len(lines) > max_lines:
        lines = lines[:max_lines] + [f"... ({len(lines) - max_lines} more lines)"]
    return "\n".join(line if len(line) <= 160 else line[:157] + "..." for line in lines)


def main():
    tester = Tester()
    tester.run()
    counts = tester.print_summary()
    tester.write_report(counts)
    raise SystemExit(1 if counts["FAIL"] else 0)


if __name__ == "__main__":
    main()
