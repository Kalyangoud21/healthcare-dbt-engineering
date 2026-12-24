"""dbt Cloud API integration for healthcare data orchestration."""

import json
import logging
import os
import time

from urllib.error import HTTPError, URLError
from urllib.request import (
    Request,
    build_opener,
    HTTPRedirectHandler
)

logger = logging.getLogger(__name__)

DBT_SUCCESS = 10
DBT_ERROR = 20
DBT_CANCELLED = 30


class NoRedirectHandler(HTTPRedirectHandler):

    def redirect_request(
        self, req, fp, code, msg, headers, newurl
    ):
        return None


class DbtCloudClient:

    def __init__(self):

        self.host = os.environ["DBT_CLOUD_HOST"].rstrip("/")
        self.account_id = os.environ["DBT_CLOUD_ACCOUNT_ID"]
        self.job_id = os.environ["DBT_CLOUD_JOB_ID"]
        self.api_token = os.environ["DBT_CLOUD_API_TOKEN"]

        if self.host != "https://xp203.us1.dbt.com":
            raise ValueError("Unexpected dbt Cloud host")

        if not self.account_id.isdigit():
            raise ValueError("Invalid dbt Cloud account ID")

        if not self.job_id.isdigit():
            raise ValueError("Invalid dbt Cloud job ID")

        if (
            not self.api_token
            or any(c.isspace() for c in self.api_token)
        ):
            raise ValueError("Invalid dbt Cloud API token")

        self.base_url = (
            f"{self.host}/api/v2/accounts/"
            f"{self.account_id}"
        )

        self.opener = build_opener(NoRedirectHandler())

    def _request(self, method, endpoint, payload=None):

        url = f"{self.base_url}/{endpoint.lstrip('/')}"

        request_body = (
            json.dumps(payload).encode("utf-8")
            if payload is not None
            else None
        )

        request = Request(
            url=url,
            data=request_body,
            method=method,
            headers={
                "Authorization": f"Token {self.api_token}",
                "Content-Type": "application/json",
                "Accept": "application/json"
            }
        )

        try:

            with self.opener.open(
                request,
                timeout=30
            ) as response:

                result = json.loads(
                    response.read().decode("utf-8")
                )

        except HTTPError as exc:

            raise RuntimeError(
                f"dbt Cloud API returned HTTP {exc.code}"
            ) from exc

        except URLError as exc:

            raise RuntimeError(
                "dbt Cloud API connection failed"
            ) from exc

        if not result.get("status", {}).get("is_success"):
            raise RuntimeError(
                "dbt Cloud API request was unsuccessful"
            )

        return result["data"]

    def trigger_job(self, batch_id):

        logger.info(
            "Triggering dbt Cloud job for batch: %s",
            batch_id
        )

        try:

            result = self._request(
                method="POST",
                endpoint=f"jobs/{self.job_id}/run/",
                payload={
                    "cause": (
                        "Healthcare Bronze ingestion "
                        f"completed | Batch ID: {batch_id}"
                    )
                }
            )

            run_id = int(result["id"])

        except Exception as exc:

            raise RuntimeError(
                "dbt submission could not be confirmed. "
                "Check dbt run history before resubmitting."
            ) from exc

        logger.info(
            "dbt Cloud job submitted | Run ID: %s",
            run_id
        )

        return run_id

    def get_run(self, run_id):

        if not str(run_id).isdigit():
            raise ValueError("Invalid dbt run ID")

        return self._request(
            method="GET",
            endpoint=f"runs/{run_id}/"
        )

    def monitor_run(
        self,
        run_id,
        timeout_seconds=1200,
        poll_interval=15
    ):

        deadline = time.monotonic() + timeout_seconds

        while time.monotonic() < deadline:

            result = self.get_run(run_id)

            status = int(result["status"])

            if int(result["job_id"]) != int(self.job_id):
                raise RuntimeError(
                    "Unexpected dbt job identity"
                )

            logger.info(
                "dbt run ID: %s | Status: %s",
                run_id,
                result.get("status_humanized", status)
            )

            if status == DBT_SUCCESS:

                logger.info(
                    "dbt Cloud execution completed successfully"
                )

                return result

            if status in (DBT_ERROR, DBT_CANCELLED):

                raise RuntimeError(
                    f"dbt run {run_id} failed or was cancelled"
                )

            time.sleep(poll_interval)

        raise TimeoutError(
            f"Monitoring timed out for dbt run {run_id}. "
            "Verify its status before triggering another run."
        )