"""
config.py  --  Where the api/ scripts find the Prefect API
==========================================================
The Prefect REST API URL and key are resolved in this order:

    1. PREFECT_API_URL (+ PREFECT_API_KEY) from the environment or .env
         Cloud: https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>
         Local: http://127.0.0.1:4200/api   (prefect server start)
    2. PREFECT_ACCOUNT_ID + PREFECT_WORKSPACE_ID (+ PREFECT_API_KEY)
         -> the Cloud workspace URL is built from the IDs
    3. The active Prefect profile -- what `prefect cloud login` saved

No credential is ever written in source code.
"""

import os

from dotenv import load_dotenv

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
load_dotenv(os.path.join(PROJECT_ROOT, ".env"))

CLOUD_BASE_URL = "https://api.prefect.cloud/api"


def _from_prefect_profile() -> tuple:
    """URL and key from the active Prefect profile, or (None, None)."""
    try:
        from prefect.settings import get_current_settings

        settings = get_current_settings()
        key = settings.api.key.get_secret_value() if settings.api.key else None
        return settings.api.url, key
    except Exception:  # prefect not installed or profile unreadable
        return None, None


class Settings:
    """Resolved Prefect API connection details + the names to look up."""

    def __init__(self):
        self.flow_name = os.getenv("PREFECT_FLOW_NAME", "telco-churn-pipeline")
        self.deployment_name = os.getenv("PREFECT_DEPLOYMENT_NAME", "telco-churn-every-2-min")
        self.timeout = int(os.getenv("PREFECT_API_TIMEOUT", "20"))

        url = os.getenv("PREFECT_API_URL", "").strip()
        key = os.getenv("PREFECT_API_KEY", "").strip()
        account = os.getenv("PREFECT_ACCOUNT_ID", "").strip()
        workspace = os.getenv("PREFECT_WORKSPACE_ID", "").strip()
        source = "PREFECT_API_URL environment variable"

        if not url and account and workspace:
            url = f"{CLOUD_BASE_URL}/accounts/{account}/workspaces/{workspace}"
            source = "PREFECT_ACCOUNT_ID + PREFECT_WORKSPACE_ID"
        if not url:
            url, profile_key = _from_prefect_profile()
            key = key or profile_key or ""
            source = "active Prefect profile"
        if not url:
            raise EnvironmentError(
                "No Prefect API configured. Run `prefect cloud login`, or set PREFECT_API_URL "
                "(or PREFECT_ACCOUNT_ID + PREFECT_WORKSPACE_ID) and PREFECT_API_KEY in .env."
            )

        self.api_url = url.rstrip("/")
        self.api_key = key
        self.source = source

    @property
    def is_cloud(self) -> bool:
        return "api.prefect.cloud" in self.api_url

    @property
    def headers(self) -> dict:
        """JSON headers, plus Bearer auth when a key is configured (Prefect Cloud)."""
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        return headers

    def describe(self) -> str:
        """Safe one-line description: never prints the API key."""
        auth = "Bearer key set" if self.api_key else "no API key"
        return f"{self.api_url} ({'Prefect Cloud' if self.is_cloud else 'self-hosted Prefect server'}, {auth}, from {self.source})"
