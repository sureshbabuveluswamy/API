"""
cleanup_runs.py  --  Tidy up the Prefect Cloud dashboard before screenshots / the demo
=====================================================================================
When the `.serve()` process stops without a clean Ctrl+C (laptop sleep, closed
terminal, killed process), the deployment's schedule stays active:

    - every 2 minutes a new run is scheduled, nobody picks it up -> "Late"
    - runs that were executing when the laptop slept stay "Running"/"Pending"
      until Prefect Cloud marks them "Crashed"

This script finds those runs through the Prefect REST API and, only when asked:

    --pause           pause the deployment's schedule (stops new Late runs)
    --delete-late     delete Late / Scheduled runs (they never started, so no
                      logs or results are lost)
    --cancel-stuck    cancel Running / Pending / Submitting runs older than --stuck-minutes

Without any flag it is a dry run: it only prints what it would do.

    python api/cleanup_runs.py                                # dry run
    python api/cleanup_runs.py --pause --delete-late --cancel-stuck

Afterwards, restart the schedule with `python flows/telco_churn_flow.py`
(.serve() un-pauses the deployment) and keep the laptop awake while it runs,
e.g. `caffeinate -i python flows/telco_churn_flow.py` on macOS.
"""

import argparse
from datetime import datetime, timedelta, timezone

from prefect_api import PrefectAPI, PrefectAPIError

LATE_STATES = ["Late", "Scheduled"]
STUCK_TYPES = ["RUNNING", "PENDING"]  # types, so "Submitting" etc. are included too


def fetch_all(api: PrefectAPI, flow_id: str, state_names: list = None, state_types: list = None) -> list:
    runs, offset = [], 0
    while True:
        page = api.filter_flow_runs(flow_id, state_names, state_types, limit=200, offset=offset)
        runs += page
        if len(page) < 200:
            return runs
        offset += 200


def main():
    parser = argparse.ArgumentParser(description="Clean up Late and stuck runs of the Telco churn deployment")
    parser.add_argument("--pause", action="store_true", help="pause the deployment schedule")
    parser.add_argument("--delete-late", action="store_true", help="delete Late / Scheduled runs")
    parser.add_argument("--cancel-stuck", action="store_true", help="cancel old Running / Pending runs")
    parser.add_argument("--stuck-minutes", type=int, default=15, help="a run older than this is stuck (default 15)")
    args = parser.parse_args()
    dry_run = not (args.pause or args.delete_late or args.cancel_stuck)

    api = PrefectAPI()
    print(f"Prefect API: {api.settings.describe()}")
    flow = api.get_flow()
    try:
        deployment = api.get_deployment()
    except PrefectAPIError:
        deployment = None

    late = fetch_all(api, flow["id"], LATE_STATES)
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=args.stuck_minutes)
    stuck = [
        r for r in fetch_all(api, flow["id"], state_types=STUCK_TYPES)
        if datetime.fromisoformat((r.get("start_time") or r["expected_start_time"]).replace("Z", "+00:00")) < cutoff
    ]

    if deployment:
        print(f"Deployment '{deployment['name']}': status {deployment.get('status')}, paused={deployment.get('paused')}")
    print(f"Late / Scheduled runs : {len(late)}")
    print(f"Stuck runs (> {args.stuck_minutes} min in Running/Pending/Submitting): {len(stuck)}")

    if dry_run:
        print("\nDry run -- nothing changed. Add --pause --delete-late --cancel-stuck to clean up.")
        return

    if args.pause and deployment and not deployment.get("paused"):
        api.set_deployment_paused(deployment["id"], True)
        print("Paused the deployment schedule.")
    if args.delete_late:
        for run in late:
            api.delete_flow_run(run["id"])
        print(f"Deleted {len(late)} Late / Scheduled runs.")
    if args.cancel_stuck:
        for run in stuck:
            api.cancel_flow_run(run["id"], "Cancelled by cleanup_runs.py: the serving process stopped")
        print(f"Cancelled {len(stuck)} stuck runs.")
    print("\nRestart the schedule with: python flows/telco_churn_flow.py")


if __name__ == "__main__":
    main()
