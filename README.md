# Telco Customer Churn — API-driven Cloud-Native DataOps Pipeline

**AIMLCZG549 · API-driven Cloud Native Solutions · Assignment I**

A cloud-based data science application with two parts:

1. **Data pipeline (10 marks):** ingestion → pre-processing → exploratory data analysis → feature importance. [Prefect](https://www.prefect.io/) runs it automatically every 2 minutes, and each run's logs appear on the Prefect Cloud dashboard.
2. **API access (5 marks):** the application's details (flow, deployment, runs, task runs, logs, artifacts) come from Prefect's built-in REST API. The API is tested with Postman and a Python test script.

> **Group 81:** Balaji Sekhar G (2025AB05110) · Suresh Babu V (2025AB05129) · Duggina Mohitha (2025AB05269) · P Ramesh Yadav (2025AA05964). All four members contributed equally; see [Team contributions](#team-contributions).

---

## 1.1 Business understanding

A telecom company loses revenue every time a customer cancels ("churns"). Winning a new customer usually costs more than keeping an existing one, so the retention team wants to know:

- **Who is likely to churn?** That tells the team who to contact before they leave.
- **Why do they churn?** Contract type, tenure, services and billing could all play a part. The answer shows which offers would help most.

**Data science problem:** binary classification of `Churn` (Yes/No) from customer account, service and billing data. Feature importance and statistical tests explain what drives churn.

## 1.2 Dataset (data ingestion)

| | |
|---|---|
| Name | IBM *Telco Customer Churn* |
| Public sources | Kaggle: <https://www.kaggle.com/datasets/blastchar/telco-customer-churn> · IBM GitHub: [`IBM/telco-customer-churn-on-icp4d`](https://github.com/IBM/telco-customer-churn-on-icp4d/blob/master/data/Telco-Customer-Churn.csv) |
| Size | **7,043 customers × 21 columns** (~950 KB) |
| Target | `Churn` — Yes 1,869 (26.5%), No 5,174 |
| Numeric | `tenure` (months), `MonthlyCharges`, `TotalCharges` |
| Categorical | gender, SeniorCitizen, Partner, Dependents, phone/internet services, Contract, PaperlessBilling, PaymentMethod |
| Data-quality issue | `TotalCharges` holds **11 blank strings**. pandas therefore reads the column as text and `isnull()` reports 0 missing values. |

The file is stored in `data/Telco-Customer-Churn.csv`. If it is missing, `DataIngestion.py` downloads it again from `DATA_URL`.

---

## Assignment requirements → where they are implemented

| Requirement | Implementation | Output |
|---|---|---|
| 1.2 Data ingestion | `tasks/DataIngestion.py`: load, schema check, minimum 1,000 rows, duplicate IDs | logs |
| 1.3 Summary statistics, data types, missing-value check | `tasks/BasicStats.py`: also detects blank strings and numbers stored as text | logs |
| 1.3 Impute missing numeric data | `tasks/Imputation.py`: text→numeric, then `SimpleImputer(median)` | `data/processed/telco_clean.csv` |
| 1.3 Normalization | `tasks/Normalization.py`: Min-Max and Z-score | `normalization_before_after.png` |
| 1.4 Binning | `tasks/Binning.py`: equal-width, equal-frequency, business tenure groups, charge bands | churn rate per bin (logs) |
| 1.4 Encoding | `tasks/Encoding.py`: binary, ordinal (Contract), one-hot | `data/processed/telco_encoded.csv` |
| 1.4 Correlation coefficients | `tasks/CorrelationCoefficient.py`: Pearson + Spearman matrices, every feature vs Churn | `correlation_heatmap.png`, `correlation_with_churn.png` |
| 1.4 Numeric ↔ numeric / numeric ↔ categorical | `tasks/PearsonCorrelation.py`: Pearson r and point-biserial r with p-values | logs |
| 1.4 Categorical ↔ categorical | `tasks/ChiSquareTest.py`: chi-square test and Cramér's V for 18 features vs Churn | `chi_square_cramers_v.png` |
| 1.4 Feature importance | `tasks/FeatureImportance.py`: Decision Tree + Random Forest, with accuracy/precision/recall/F1/ROC-AUC | `dt_/rf_feature_importance.png`, `feature_importance.csv` |
| 1.4 Univariate and bivariate charts | `tasks/Visualization.py`: 3 univariate + 3 bivariate figures | `uni_*.png`, `bi_*.png` |
| 1.5 Workflow automating 1.3 + 1.4 | `flows/telco_churn_flow.py`: 12 Prefect tasks in one flow | Prefect flow run |
| 1.5 Schedule every 2 minutes | `.serve(interval=120)` (or `prefect.yaml`) | deployment `telco-churn-every-2-min` |
| 1.5 Log all activity, show on a cloud dashboard | every task logs to Prefect Cloud, plus 3 artifacts per run | Prefect Cloud UI |
| 3.1 Built-in APIs | `api/prefect_api.py`: 8 Prefect REST endpoints | — |
| 3.2 Display ≥ 4 application details | `api/app_details.py`: 7 sections (flow, deployment, run stats, runs, task runs, artifacts, logs) | console, `output/app_details.json` |
| 3.3 API testing + documentation | `postman/` collection (12 requests with status-code tests), `api/test_api.py`, [docs/API_TESTING.md](docs/API_TESTING.md) | `output/api_test_report.md` |

All charts are written to `output/`, and intermediate datasets to `data/processed/`. Both are re-created on every run.

---

## Project structure

```
API/
├── README.md
├── requirements.txt
├── .env.example                  # copy to .env (git-ignored)
├── prefect.yaml                  # optional work-pool deployment (Option B)
├── data/
│   └── Telco-Customer-Churn.csv  # raw public dataset
├── tasks/                        # one script per pipeline step; each runs on its own too
│   ├── common.py                 # shared paths, column names, logging
│   ├── DataIngestion.py          # 1.2
│   ├── BasicStats.py             # 1.3
│   ├── Imputation.py             # 1.3
│   ├── Normalization.py          # 1.3
│   ├── Binning.py                # 1.4
│   ├── Encoding.py               # 1.4
│   ├── ChiSquareTest.py          # 1.4
│   ├── CorrelationCoefficient.py # 1.4
│   ├── PearsonCorrelation.py     # 1.4
│   ├── Visualization.py          # 1.4
│   └── FeatureImportance.py      # 1.4
├── flows/
│   └── telco_churn_flow.py       # 1.5 Prefect flow + 2-minute schedule
├── api/
│   ├── config.py                 # where to find the Prefect API (no hard-coded secrets)
│   ├── prefect_api.py            # 3.1 REST client
│   ├── app_details.py            # 3.2 display application details
│   ├── test_api.py               # 3.3 automated API tests + report
│   └── cleanup_runs.py           # tidy up Late / stuck runs (dry run by default)
├── postman/                      # 3.3 Postman collection + environments
├── docs/
│   └── API_TESTING.md            # 3.3 API documentation
└── output/                       # generated charts and reports (git-ignored)
```

The pipeline steps pass data along in this order:

```
DataIngestion ─► BasicStats
      └─► Imputation ─► Normalization
               ├─► Binning ─► ChiSquareTest, Visualization
               ├─► Encoding ─► CorrelationCoefficient, FeatureImportance
               └─► PearsonCorrelation
                                     ─► publish-summary (Prefect artifacts)
```

---

## Setup

```bash
cd API
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
```

Needs **Python 3.11 or newer** (Prefect 3.9 requires it). Tested with Python 3.13, Prefect 3.9.6, pandas 3.1 and scikit-learn 1.9. The task scripts also work with pandas 2.2.

### Connect to Prefect Cloud (one time, per group member)

1. Sign up at <https://app.prefect.cloud> and create a workspace.
2. Create an API key: profile menu → **API keys** → *Create API key*. Copy it; it starts with `pnu_`.
3. Log in from the terminal:
   ```bash
   prefect cloud login -k <your-api-key>      # pick your workspace when asked
   ```
   This saves the Cloud URL and key in your Prefect profile. The flow and the `api/` scripts both pick them up, so nothing else is needed.
   As an alternative, put `PREFECT_API_URL` and `PREFECT_API_KEY` in `.env` (see `.env.example`). Your account and workspace IDs are in the browser URL: `app.prefect.cloud/account/<ACCOUNT_ID>/workspace/<WORKSPACE_ID>/…`

Never commit `.env` or an API key. `.gitignore` already excludes `.env`.

---

## Running the pipeline

**Run one step on its own** (handy while developing; logs go to the console):
```bash
python tasks/BasicStats.py
python tasks/ChiSquareTest.py
```

**Run the whole flow once** (shows up in Prefect Cloud as a manual run):
```bash
python flows/telco_churn_flow.py --once
```

**Option A — schedule every 2 minutes (recommended):**
```bash
python flows/telco_churn_flow.py
```
This creates the deployment `telco-churn-every-2-min` in Prefect Cloud with a 120-second interval schedule, then keeps running and executes each scheduled run. Leave the terminal open. On macOS, keep the laptop awake while it serves, otherwise runs stall mid-way and are later marked *Crashed*:
```bash
caffeinate -i python flows/telco_churn_flow.py
```
Stop it with Ctrl+C: Prefect then pauses the schedule, so no runs pile up as "Late". Run the command again to resume. If the process stops any other way (sleep, closed terminal, killed process), the schedule stays active and Late / stuck runs pile up. To clean them up before taking screenshots:
```bash
python api/cleanup_runs.py                                      # dry run: counts only
python api/cleanup_runs.py --pause --delete-late --cancel-stuck  # pause, delete Late runs, cancel stuck runs
```

**Option B — work pool and worker** (Prefect Cloud stores the deployment; the worker clones the GitHub repo):
```bash
prefect work-pool create telco-process-pool --type process
prefect deploy --all
prefect worker start --pool telco-process-pool
```
For Option B, push the code to GitHub first, because the worker clones it. Use only one option at a time.

### What to look at on the Prefect Cloud dashboard
- **Runs:** a new run of `telco-churn-pipeline` every 2 minutes, with its state and duration.
- **A flow run:** the 12 task runs in order (`1-data-ingestion` … `12-publish-summary`) on the graph or timeline.
- **Logs tab:** every log line from the flow and from each task script (`telco.BasicStats`, `telco.Imputation`, …).
- **Artifacts tab:** `telco-churn-run-summary` (key results), `telco-churn-feature-importance` and `telco-churn-chi-square` tables.
- **Deployments → telco-churn-every-2-min:** the schedule ("every 2 minutes") and its upcoming runs.

---

## API access (Sub-objective 2)

The scheduled flow must have run at least once first.

```bash
python api/app_details.py --save   # 3.2: shows 7 application details from the API
python api/test_api.py             # 3.3: 12 API tests, writes output/api_test_report.md
```

Task runs, artifacts and logs are read from the **latest completed** run, so a crashed or cancelled run never hides the results.

For Postman: import `postman/Telco_Churn_Prefect_API.postman_collection.json` and `postman/Prefect_Cloud.postman_environment.json`. Set `baseUrl` and `apiKey` in the environment, then run the requests in order. Full details, endpoints and expected status codes are in **[docs/API_TESTING.md](docs/API_TESTING.md)**.

---

## Key findings (from the pipeline's own output)

| Finding | Evidence |
|---|---|
| **Contract type is the strongest churn driver.** Month-to-month customers churn at 42.7%, two-year customers at 2.8%. | Chi-square Cramér's V 0.41; Decision Tree importance 0.48 |
| **New customers churn most:** 47.4% in the first year vs 9.5% after 4+ years. | `tenure_group` binning; point-biserial r(tenure, Churn) = −0.35 |
| Fiber-optic internet (41.9%) and electronic-check payment (45.3%) have high churn. | `bi_churn_rate_by_category.png` |
| No online security or tech support → more churn. | correlation with Churn +0.34 each |
| Gender and phone service are **not** related to churn. | chi-square p = 0.49 and 0.34 |
| `tenure` and `TotalCharges` are strongly correlated (r = 0.83). | Pearson test |
| Random Forest: accuracy 0.805, ROC-AUC 0.837, recall 0.53. Top features: tenure, TotalCharges, Contract, MonthlyCharges. | `FeatureImportance.py` |

Missing values: all 11 blank `TotalCharges` rows belong to customers with `tenure = 0` (not billed yet). The pipeline imputes the median, as the assignment asks, and notes in the logs that 0 would also be a reasonable fill.

---

## Report and video checklist

Screenshots for the report, named with the group ID (Group 81), e.g. `Group81.docx` or `Group81.pdf`:
- [ ] Dataset source page (Kaggle) and `BasicStats` output: summary stats, dtypes, the 11 hidden blanks
- [ ] Imputation before/after, `normalization_before_after.png`
- [ ] Binning tables, encoding sample, chi-square table and chart, correlation heatmaps
- [ ] All `uni_*` and `bi_*` charts, feature-importance charts and metrics
- [ ] Prefect Cloud: deployment page showing "every 2 minutes", Runs list with several scheduled runs, one run's task graph, Logs tab, Artifacts tab
- [ ] `python api/app_details.py` output (≥ 4 details)
- [ ] Postman: each request with the response body, status code and Test Results; the 404, 422 and 401 cases
- [ ] `output/api_test_report.md` summary table
- [ ] Contribution of each member (equal, 25% each; see below)

Video: show the code structure → `python flows/telco_churn_flow.py` → Prefect Cloud receiving a run every 2 minutes (task graph, logs, artifacts) → the same runs in the BITS Prayogshala lab → charts in `output/` → `app_details.py` → the Postman collection run.

## Team contributions

**Group 81.** All four members contributed equally to every part of the assignment: business understanding and dataset selection, the data pipeline (pre-processing and EDA), DataOps with Prefect Cloud, API access and testing, and the report and video.

| # | Member | BITS ID | Share of the work |
|---|---|---|---|
| 1 | Balaji Sekhar G | 2025AB05110 | 25% |
| 2 | Suresh Babu V | 2025AB05129 | 25% |
| 3 | Duggina Mohitha | 2025AB05269 | 25% |
| 4 | P Ramesh Yadav | 2025AA05964 | 25% |
