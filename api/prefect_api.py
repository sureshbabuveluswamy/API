"""
prefect_api.py  --  Sub-objective 2, step 3.1: Prefect's built-in REST API
==========================================================================
A small client for the Prefect REST API (Prefect Cloud or a local
Prefect server -- same endpoints). Every call records its method, path,
HTTP status code and response time, which api/test_api.py uses for the
API test report.

Endpoints used (all relative to the workspace API URL):

    GET  /flows/name/{flow_name}                          flow details
    GET  /deployments/name/{flow_name}/{deployment_name}  deployment, schedule, status
    POST /flow_runs/count                                 number of runs (by state)
    POST /flow_runs/filter                                recent flow runs
    GET  /flow_runs/{id}                                  one flow run
    POST /task_runs/filter                                task runs of a flow run
    POST /logs/filter                                     log lines of a flow run
    POST /artifacts/filter                                artifacts of a flow run

Maintenance endpoints (used only by api/cleanup_runs.py):

    PATCH  /deployments/{id}                              pause / resume the schedule
    POST   /flow_runs/{id}/set_state                      cancel a stuck run
    DELETE /flow_runs/{id}                                delete a run that never started

Reference: https://docs.prefect.io/v3/api-ref/rest-api
"""

import time
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import quote

import requests

from config import Settings

FINISHED_STATES = ["COMPLETED", "FAILED", "CRASHED", "CANCELLED"]


@dataclass
class ApiCall:
    """One HTTP request/response, kept for reporting."""
    method: str
    path: str
    status: int
    elapsed_ms: float
    request_body: Optional[dict] = None
    response_body: Any = None


class PrefectAPIError(Exception):
    def __init__(self, call: ApiCall):
        self.call = call
        super().__init__(f"{call.method} {call.path} -> HTTP {call.status}: {str(call.response_body)[:300]}")


class PrefectAPI:
    def __init__(self, settings: Settings = None):
        self.settings = settings or Settings()
        self.history: list = []

    # --- low-level request ----------------------------------------------------
    def request(self, method: str, path: str, body: dict = None, expected=(200,), headers: dict = None):
        """
        Send one request; raise PrefectAPIError if the status is not in `expected`.
        expected=None accepts any status (used by test_api.py to check error codes).
        """
        started = time.perf_counter()
        response = requests.request(
            method, f"{self.settings.api_url}{path}",
            headers=headers or self.settings.headers, json=body, timeout=self.settings.timeout,
        )
        try:
            payload = response.json() if response.content else None
        except ValueError:
            payload = response.text
        call = ApiCall(method, path, response.status_code,
                       round((time.perf_counter() - started) * 1000, 1), body, payload)
        self.history.append(call)
        if expected is not None and response.status_code not in expected:
            raise PrefectAPIError(call)
        return payload

    # --- 3.1 application details ------------------------------------------------
    def get_flow(self, flow_name: str = None) -> dict:
        """Flow details: id, name, created/updated, tags."""
        name = flow_name or self.settings.flow_name
        return self.request("GET", f"/flows/name/{quote(name, safe='')}")

    def get_deployment(self, flow_name: str = None, deployment_name: str = None) -> dict:
        """Deployment details: schedule, status, paused, work pool, tags, entrypoint."""
        flow_name = flow_name or self.settings.flow_name
        deployment_name = deployment_name or self.settings.deployment_name
        return self.request("GET", f"/deployments/name/{quote(flow_name, safe='')}/{quote(deployment_name, safe='')}")

    def count_flow_runs(self, flow_id: str, state_types: list = None) -> int:
        """Number of flow runs of this flow, optionally only in the given state types."""
        body = {"flows": {"id": {"any_": [flow_id]}}}
        if state_types:
            body["flow_runs"] = {"state": {"type": {"any_": state_types}}}
        return self.request("POST", "/flow_runs/count", body)

    def list_flow_runs(self, flow_id: str, limit: int = 10, state_types: list = None) -> list:
        """Most recent flow runs of this flow (finished runs by default, newest first)."""
        body = {
            "flows": {"id": {"any_": [flow_id]}},
            "flow_runs": {"state": {"type": {"any_": state_types or FINISHED_STATES}}},
            "sort": "START_TIME_DESC",
            "limit": limit,
        }
        return self.request("POST", "/flow_runs/filter", body)

    def get_flow_run(self, flow_run_id: str) -> dict:
        return self.request("GET", f"/flow_runs/{flow_run_id}")

    def list_task_runs(self, flow_run_id: str) -> list:
        """All task runs of one flow run, in execution order."""
        body = {"task_runs": {"flow_run_id": {"any_": [flow_run_id]}}, "sort": "EXPECTED_START_TIME_ASC", "limit": 50}
        return self.request("POST", "/task_runs/filter", body)

    def get_flow_run_logs(self, flow_run_id: str, limit: int = 200) -> list:
        """Log lines of one flow run (flow + task logs), oldest first."""
        body = {"logs": {"flow_run_id": {"any_": [flow_run_id]}}, "sort": "TIMESTAMP_ASC", "limit": limit}
        return self.request("POST", "/logs/filter", body)

    def list_artifacts(self, flow_run_id: str) -> list:
        """Artifacts (run summary, tables) published by one flow run."""
        body = {"artifacts": {"flow_run_id": {"any_": [flow_run_id]}}, "sort": "CREATED_DESC", "limit": 20}
        return self.request("POST", "/artifacts/filter", body)

    # --- maintenance (api/cleanup_runs.py) ---------------------------------------
    def filter_flow_runs(self, flow_id: str, state_names: list = None, state_types: list = None,
                         limit: int = 200, offset: int = 0) -> list:
        """Flow runs of this flow by state NAME (e.g. "Late") or state TYPE (e.g. "PENDING")."""
        state = {"name": {"any_": state_names}} if state_names else {"type": {"any_": state_types}}
        body = {
            "flows": {"id": {"any_": [flow_id]}},
            "flow_runs": {"state": state},
            "sort": "EXPECTED_START_TIME_ASC", "limit": limit, "offset": offset,
        }
        return self.request("POST", "/flow_runs/filter", body)

    def set_deployment_paused(self, deployment_id: str, paused: bool) -> None:
        """Pause (no new scheduled runs) or resume a deployment's schedule."""
        self.request("PATCH", f"/deployments/{deployment_id}", {"paused": paused}, expected=(200, 204))

    def cancel_flow_run(self, flow_run_id: str, message: str) -> dict:
        """Force a flow run into the Cancelled state."""
        body = {"state": {"type": "CANCELLED", "name": "Cancelled", "message": message}, "force": True}
        return self.request("POST", f"/flow_runs/{flow_run_id}/set_state", body, expected=(200, 201))

    def delete_flow_run(self, flow_run_id: str) -> None:
        # 404: already gone (Prefect deletes scheduled runs itself when a deployment is paused)
        self.request("DELETE", f"/flow_runs/{flow_run_id}", expected=(200, 204, 404))
