# API Access, Testing and Documentation (Sub-objective 2)

This part uses **Prefect's built-in REST API**. It is the same API the Prefect Cloud dashboard uses, so every detail shown on the dashboard can also be read from code or from an API client.

## Base URL and authentication

| | Prefect Cloud | Local Prefect server (testing) |
|---|---|---|
| Base URL | `https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>` | `http://127.0.0.1:4200/api` |
| Auth header | `Authorization: Bearer <PREFECT_API_KEY>` | none |
| Content type | `application/json` | `application/json` |

- `ACCOUNT_ID` and `WORKSPACE_ID`: copy them from the browser address bar while you are in your workspace: `app.prefect.cloud/account/<ACCOUNT_ID>/workspace/<WORKSPACE_ID>/dashboard`.
- API key: Prefect Cloud → profile menu → **API keys**. Keep it in `.env` or a Postman *secret* variable. Never put it in code, screenshots or git.

## 3.1 Endpoints used

| # | Detail | Method and path | Body (JSON) |
|---|---|---|---|
| 1 | Flow details | `GET /flows/name/telco-churn-pipeline` | — |
| 2 | Deployment, schedule, status | `GET /deployments/name/telco-churn-pipeline/telco-churn-every-2-min` | — |
| 3 | Number of flow runs | `POST /flow_runs/count` | `{"flows": {"id": {"any_": ["<flow_id>"]}}}` |
| 4 | Recent finished flow runs | `POST /flow_runs/filter` | `{"flows": {"id": {"any_": ["<flow_id>"]}}, "flow_runs": {"state": {"type": {"any_": ["COMPLETED","FAILED","CRASHED","CANCELLED"]}}}, "sort": "START_TIME_DESC", "limit": 5}` |
| 5 | One flow run | `GET /flow_runs/<flow_run_id>` | — |
| 6 | Task runs of a run | `POST /task_runs/filter` | `{"task_runs": {"flow_run_id": {"any_": ["<flow_run_id>"]}}, "sort": "EXPECTED_START_TIME_ASC", "limit": 50}` |
| 7 | Logs of a run | `POST /logs/filter` | `{"logs": {"flow_run_id": {"any_": ["<flow_run_id>"]}}, "sort": "TIMESTAMP_ASC", "limit": 200}` |
| 8 | Artifacts of a run | `POST /artifacts/filter` | `{"artifacts": {"flow_run_id": {"any_": ["<flow_run_id>"]}}, "sort": "CREATED_DESC", "limit": 20}` |

Flow runs are filtered with `flows.id`. The `flow_runs` filter has no `flow_id` field, so a body that uses it is rejected with 422. Look up the flow and deployment by **name**: then the only values you need are the account ID, workspace ID and API key.

Code: [`api/prefect_api.py`](../api/prefect_api.py) wraps each endpoint and records method, path, status code and response time for every call.

## 3.2 Displaying application details

```bash
python api/app_details.py          # add --save to also write output/app_details.json
```

It prints 7 details, more than the 4 the assignment requires:

1. **Flow**: name, id, created, updated
2. **Deployment**: status (`READY`), paused flag, schedule (`every 120 seconds`), work pool, entrypoint, tags, last polled
3. **Flow-run statistics**: total, completed, failed/crashed, scheduled, running
4. **Recent finished runs**: name, state, start time, duration, scheduled or manual
5. **Task runs of the latest run**: the 12 pipeline steps with state and duration
6. **Artifacts of the latest run**: plus the run-summary table (rows, missing values, churn rate, model metrics)
7. **Latest log lines of the latest run**

It ends with a list of every API call it made, each with its HTTP status and response time.

## 3.3 Testing

### A. Postman (screenshots for the report)

1. Postman → **Import** → select both:
   - `postman/Telco_Churn_Prefect_API.postman_collection.json`
   - `postman/Prefect_Cloud.postman_environment.json` (or `Prefect_Local.postman_environment.json`)
2. Choose the **Prefect Cloud** environment and set:
   - `baseUrl` = `https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>`
   - `apiKey` = your `pnu_…` key (the variable type is *secret*)
3. Send the requests **in order**. Request 01 stores `flowId` and request 04 stores `flowRunId` as collection variables for the later requests. You can also click **Run collection** to run all 12 and get one results page.
4. For each request, screenshot the request (method, URL, body), the response body, the **status code** and the **Test Results** tab.

| # | Request | Expected status | Tests inside the request |
|---|---|---|---|
| 01 | Get flow by name | **200 OK** | name matches; response under 3 s; saves `flowId` |
| 02 | Get deployment by name | **200 OK** | schedule interval = 120 s; not paused |
| 03 | Count flow runs | **200 OK** | positive integer |
| 04 | List recent flow runs | **200 OK** | non-empty list; saves `flowRunId` |
| 05 | Get flow run by id | **200 OK** | returns the requested id |
| 06 | List task runs of the flow run | **200 OK** | contains `1-data-ingestion` |
| 07 | Get logs of the flow run | **200 OK** | non-empty list |
| 08 | List artifacts of the flow run | **200 OK** | contains `telco-churn-run-summary` |
| 09 | [Negative] Unknown flow name | **404 Not Found** | status |
| 10 | [Negative] Unknown flow run id | **404 Not Found** | status |
| 11 | [Negative] Malformed filter body (`"limit": "not-a-number"`) | **422 Unprocessable Entity** | status |
| 12 | [Negative] Invalid API key | **401 Unauthorized** | status (Prefect Cloud only; a local server has no authentication and answers 200) |

### B. Scripted test run (repeatable check)

```bash
python api/test_api.py
```

This sends the same 12 requests, checks each status code and response body, prints a PASS/FAIL table, and writes **`output/api_test_report.md`**. The report has a summary table plus a request/response sample for every call, which you can paste into the report. The exit code is 1 if any test fails.

Result against Group 81's Prefect Cloud workspace (6 Dec 2026, after two scheduled runs):

```
 #  Result Expected  Got      ms  Request                                    Test / note
 1  PASS        200  200   286.4  GET /flows/name/telco-churn-pipeline       Get flow by name
 2  PASS        200  200   279.1  GET /deployments/name/telco-churn-pip...   Get deployment by name -- status READY, every 120s, paused=False
 3  PASS        200  200   323.1  POST /flow_runs/count                      Count flow runs -- 62 flow runs
 4  PASS        200  200   369.4  POST /flow_runs/filter                     List recent flow runs -- latest 'impossible-hound' is Completed
 5  PASS        200  200   312.1  GET /flow_runs/<id>                        Get flow run by id -- state Completed, 3.75s
 6  PASS        200  200   353.3  POST /task_runs/filter                     List task runs of a flow run -- 12 task runs, states ['Completed']
 7  PASS        200  200   449.8  POST /logs/filter                          Get logs of a flow run -- 89 log lines from 13 loggers
 8  PASS        200  200   310.6  POST /artifacts/filter                     List artifacts of a flow run -- 3 artifacts
 9  PASS        404  404   454.8  GET /flows/name/flow-that-does-not-exist   [negative] Unknown flow name
10  PASS        404  404   330.9  GET /flow_runs/00000000-0000-...           [negative] Unknown flow-run id
11  PASS        422  422   485.9  POST /flow_runs/filter                     [negative] Malformed filter body
12  PASS        401  401   443.8  GET /flows/name/telco-churn-pipeline       [negative] Invalid API key

12 passed, 0 failed, 0 skipped
```

Against a local Prefect server, test 12 is skipped because the local server has no authentication.

## Sample request / response

**Request**
```http
GET https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>/deployments/name/telco-churn-pipeline/telco-churn-every-2-min
Authorization: Bearer <PREFECT_API_KEY>
```

**Response: 200 OK** (shortened)
```json
{
  "id": "db918513-32d5-4c61-8d90-9921c922be86",
  "name": "telco-churn-every-2-min",
  "description": "Runs the Telco churn pipeline every 120 seconds",
  "flow_id": "e35aa019-e622-41b7-b508-4a7582237314",
  "paused": false,
  "status": "READY",
  "schedules": [
    {
      "schedule": {"interval": 120.0, "anchor_date": "2026-12-06T10:57:22.374323Z", "timezone": "UTC"},
      "active": true
    }
  ],
  "tags": ["telco-churn", "dataops", "assignment-1"],
  "entrypoint": "flows/telco_churn_flow.py:telco_churn_pipeline",
  "work_pool_name": null
}
```

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `401 Unauthorized` on every request | Wrong or expired API key, or the key belongs to another account. Create a new key. |
| `404` on the flow or deployment | The flow has not run in this workspace yet. Run `python flows/telco_churn_flow.py` first. Check that `baseUrl` points at the right workspace. |
| `404` on request 05–08 in Postman | `flowRunId` is empty. Send request 04 first, or check that there is at least one completed run (request 04 and `test_api.py` only pick COMPLETED runs). |
| `422 Unprocessable Entity` | The JSON body does not match Prefect's filter schema, e.g. a misspelled field or a wrong type. |
| `No Prefect API configured` from the scripts | Run `prefect cloud login`, or set `PREFECT_API_URL` and `PREFECT_API_KEY` in `.env`. |
