"""
app_details.py  --  Sub-objective 2, step 3.2: display application details
==========================================================================
Fetches the pipeline's details from the Prefect REST API (see
prefect_api.py) and prints them as readable sections:

    1. Flow            name, id, created / updated, tags
    2. Deployment      status, schedule (every 120 s), paused?, work pool, entrypoint
    3. Run statistics  total / completed / failed / scheduled flow runs
    4. Recent runs     last N finished flow runs: state, start time, duration
    5. Task runs       the 12 task runs of the latest completed run, with states and durations
    6. Artifacts       artifacts published by the latest completed run (+ the run summary)
    7. Logs            the last log lines of the latest completed run

Run:
    python api/app_details.py                 # all sections
    python api/app_details.py --runs 10       # show 10 recent runs
    python api/app_details.py --save          # also write output/app_details.json
"""

import argparse
import json
import logging
import os
from datetime import datetime

import pandas as pd

from config import PROJECT_ROOT
from prefect_api import PrefectAPI, PrefectAPIError

pd.set_option("display.width", 200)
pd.set_option("display.max_colwidth", 60)


def fmt_time(value: str) -> str:
    """ISO timestamp -> '2026-12-06 10:57:01 UTC'."""
    if not value:
        return "-"
    return datetime.fromisoformat(value.replace("Z", "+00:00")).strftime("%Y-%m-%d %H:%M:%S UTC")


def section(number: int, title: str) -> None:
    print(f"\n{'=' * 78}\n[{number}] {title}\n{'=' * 78}")


def show_fields(fields: dict) -> None:
    width = max(len(k) for k in fields)
    for key, value in fields.items():
        print(f"  {key:<{width}} : {value}")


def show_table(rows: list, columns: list) -> None:
    if not rows:
        print("  (none)")
        return
    print(pd.DataFrame(rows)[columns].to_string(index=False))


def describe_schedule(deployment: dict) -> str:
    schedules = deployment.get("schedules") or []
    if not schedules:
        return "no schedule"
    parts = []
    for item in schedules:
        sched = item.get("schedule", {})
        if "interval" in sched:
            text = f"every {sched['interval']:.0f} seconds"
        elif "cron" in sched:
            text = f"cron '{sched['cron']}'"
        else:
            text = json.dumps(sched)
        parts.append(f"{text} ({'active' if item.get('active') else 'inactive'}, {sched.get('timezone', 'UTC')})")
    return "; ".join(parts)


def collect(api: PrefectAPI, recent: int) -> dict:
    """Call every endpoint and return the raw responses."""
    flow = api.get_flow()
    try:
        deployment = api.get_deployment()
    except PrefectAPIError as err:
        if err.call.status != 404:
            raise
        deployment = None

    counts = {
        "total": api.count_flow_runs(flow["id"]),
        "completed": api.count_flow_runs(flow["id"], ["COMPLETED"]),
        "failed / crashed": api.count_flow_runs(flow["id"], ["FAILED", "CRASHED"]),
        "scheduled / pending": api.count_flow_runs(flow["id"], ["SCHEDULED", "PENDING"]),
        "running": api.count_flow_runs(flow["id"], ["RUNNING"]),
    }
    runs = api.list_flow_runs(flow["id"], limit=recent)
    # Task runs, artifacts and logs come from the latest COMPLETED run: a crashed
    # or cancelled run has no artifacts and only part of its task runs.
    completed = api.list_flow_runs(flow["id"], limit=1, state_types=["COMPLETED"])
    latest = completed[0] if completed else (runs[0] if runs else None)
    return {
        "flow": flow,
        "deployment": deployment,
        "run_counts": counts,
        "recent_runs": runs,
        "latest_run": latest,
        "latest_task_runs": api.list_task_runs(latest["id"]) if latest else [],
        "latest_artifacts": api.list_artifacts(latest["id"]) if latest else [],
        "latest_logs": api.get_flow_run_logs(latest["id"]) if latest else [],
    }


def display(details: dict, api: PrefectAPI, log_lines: int = 12) -> None:
    flow, deployment = details["flow"], details["deployment"]
    print(f"Prefect API: {api.settings.describe()}")

    section(1, "Flow")
    show_fields({
        "Name": flow["name"], "ID": flow["id"],
        "Created": fmt_time(flow["created"]), "Updated": fmt_time(flow["updated"]),
        "Tags": ", ".join(flow.get("tags") or []) or "-",
    })

    section(2, "Deployment")
    if deployment is None:
        print(f"  Deployment '{api.settings.deployment_name}' not found -- start it with: python flows/telco_churn_flow.py")
    else:
        show_fields({
            "Name": deployment["name"], "ID": deployment["id"],
            "Status": deployment.get("status", "-"),
            "Paused": deployment.get("paused"),
            "Schedule": describe_schedule(deployment),
            "Work pool": deployment.get("work_pool_name") or "none (served by a local process via .serve())",
            "Entrypoint": deployment.get("entrypoint", "-"),
            "Tags": ", ".join(deployment.get("tags") or []),
            "Last polled": fmt_time(deployment.get("last_polled")),
            "Description": deployment.get("description") or "-",
        })

    section(3, "Flow run statistics")
    show_fields(details["run_counts"])

    section(4, f"Recent finished flow runs (latest {len(details['recent_runs'])})")
    show_table([{
        "run name": r["name"], "state": r["state_name"],
        "started": fmt_time(r.get("start_time")),
        "duration (s)": round(r.get("total_run_time") or 0, 2),
        "from deployment": "yes" if r.get("deployment_id") else "no (manual run)",
    } for r in details["recent_runs"]], ["run name", "state", "started", "duration (s)", "from deployment"])

    latest = details["latest_run"]
    section(5, f"Task runs of the latest completed run ({latest['name'] if latest else '-'})")
    show_table([{
        "task": t["name"], "state": t["state_name"],
        "duration (s)": round(t.get("total_run_time") or 0, 3),
    } for t in details["latest_task_runs"]], ["task", "state", "duration (s)"])

    section(6, "Artifacts published by the latest completed run")
    show_table([{
        "key": a.get("key"), "type": a.get("type"), "description": a.get("description"),
    } for a in details["latest_artifacts"]], ["key", "type", "description"])
    summary = next((a for a in details["latest_artifacts"] if a.get("key") == "telco-churn-run-summary"), None)
    if summary:
        print("\n" + summary["data"])

    logs = details["latest_logs"]
    section(7, f"Latest log lines of the latest completed run (last {log_lines} of {len(logs)})")
    for line in logs[-log_lines:]:
        message = line["message"].splitlines()[0][:110]
        print(f"  {fmt_time(line['timestamp'])}  {logging.getLevelName(line['level']):<7} {line['name']:<28} {message}")


def main():
    parser = argparse.ArgumentParser(description="Show the Telco churn pipeline's details from the Prefect API")
    parser.add_argument("--runs", type=int, default=5, help="number of recent flow runs to show")
    parser.add_argument("--save", action="store_true", help="also write output/app_details.json")
    args = parser.parse_args()

    api = PrefectAPI()
    details = collect(api, args.runs)
    display(details, api)

    print(f"\n{len(api.history)} API calls made:")
    for call in api.history:
        print(f"  {call.method:<4} {call.path:<60} -> HTTP {call.status} ({call.elapsed_ms} ms)")

    if args.save:
        path = os.path.join(PROJECT_ROOT, "output", "app_details.json")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as handle:
            json.dump(details, handle, indent=2, default=str)
        print(f"\nSaved raw API responses to {path}")


if __name__ == "__main__":
    main()
