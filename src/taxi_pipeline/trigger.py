from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable
from datetime import UTC, date, datetime

DAG_ID = "chicago_taxi_pipeline"
SUMMARY_TASKS = (
    "bronze_summary",
    "build_silver",
    "check_quality",
    "build_gold",
    "publish_postgres",
)
FAILED_STATES = {"failed", "upstream_failed"}
FINAL_STATES = {"success", "failed"}
MAX_POLL_ERRORS = 6


class ApiError(RuntimeError):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"HTTP {status}: {message}")
        self.status = status


def _error_detail(body: bytes) -> str:
    text = body.decode(errors="replace")
    try:
        parsed = json.loads(text)
    except ValueError:
        return text[:500]
    if isinstance(parsed, dict) and (parsed.get("detail") or parsed.get("title")):
        return str(parsed.get("detail") or parsed["title"])[:500]
    return text[:500]


class AirflowApi:
    def __init__(self, base_url: str, user: str, password: str, timeout: float = 30) -> None:
        self.base_url = base_url.rstrip("/")
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}", "Content-Type": "application/json"}
        self.timeout = timeout

    def call(self, method: str, path: str, body: dict | None = None) -> dict:
        request = urllib.request.Request(
            f"{self.base_url}{path}",
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers=self.headers,
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as exc:
            raise ApiError(exc.code, _error_detail(exc.read())) from exc
        except OSError as exc:
            raise ApiError(0, str(exc)) from exc


def build_conf(start: date, end: date, force: bool, enforce_quality: bool = True) -> dict:
    if end <= start:
        raise ValueError(f"--end {end} must be after --start {start}")
    return {
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "force_download": force,
        "enforce_quality_gate": enforce_quality,
    }


def new_run_id(now: datetime) -> str:
    return f"make__{now:%Y%m%dT%H%M%SZ}"


def summarize_states(task_instances: list[dict]) -> str:
    counts = Counter(ti.get("state") or "none" for ti in task_instances)
    return ", ".join(f"{state} {counts[state]}" for state in sorted(counts))


def failed_tasks(task_instances: list[dict]) -> list[str]:
    names = []
    for ti in task_instances:
        if ti.get("state") in FAILED_STATES:
            index = ti.get("map_index", -1)
            suffix = f"[{index}]" if index is not None and index >= 0 else ""
            names.append(f"{ti['task_id']}{suffix} ({ti['state']})")
    return sorted(names)


def wait_until_ready(
    api: AirflowApi,
    timeout: float,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> dict:
    deadline = clock() + timeout
    last_error = "not contacted yet"
    while clock() < deadline:
        try:
            dag = api.call("GET", f"/dags/{DAG_ID}")
            errors = api.call("GET", "/importErrors").get("import_errors", [])
            if errors:
                files = ", ".join(error.get("filename", "?") for error in errors)
                raise SystemExit(f"Airflow reports DAG import errors in: {files}")
            return dag
        except ApiError as exc:
            if exc.status in (401, 403):
                raise SystemExit(
                    f"Airflow rejected the credentials ({exc}); "
                    "check AIRFLOW_ADMIN_USER and AIRFLOW_ADMIN_PASSWORD"
                ) from exc
            last_error = str(exc)
        sleep(5)
    raise SystemExit(f"Airflow API not ready after {timeout:.0f}s: {last_error}")


def task_instances(api: AirflowApi, run_id: str) -> list[dict]:
    path = f"/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances?limit=1000"
    return api.call("GET", path).get("task_instances", [])


def print_results(api: AirflowApi, run_id: str) -> None:
    for task_id in SUMMARY_TASKS:
        path = f"/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances/{task_id}/xcomEntries/return_value"
        try:
            value = api.call("GET", path).get("value")
        except ApiError:
            continue
        print(f"  {task_id}: {value}")


def run(args: argparse.Namespace, api: AirflowApi) -> int:
    conf = build_conf(args.start, args.end, args.force, not args.quality_warn_only)
    dag = wait_until_ready(api, args.ready_timeout)
    if dag.get("is_paused"):
        api.call("PATCH", f"/dags/{DAG_ID}", {"is_paused": False})

    run_id = new_run_id(datetime.now(UTC))
    api.call("POST", f"/dags/{DAG_ID}/dagRuns", {"dag_run_id": run_id, "conf": conf})
    print(f"triggered {DAG_ID} run {run_id} with {conf}", flush=True)
    print(f"follow it at {args.ui_url}/dags/{DAG_ID}/grid?dag_run_id={run_id}", flush=True)

    started = time.monotonic()
    state, last_line, errors = None, "", 0
    while time.monotonic() - started < args.timeout:
        try:
            state = api.call("GET", f"/dags/{DAG_ID}/dagRuns/{run_id}").get("state")
            line = summarize_states(task_instances(api, run_id))
        except ApiError as exc:
            errors += 1
            if errors >= MAX_POLL_ERRORS:
                print(
                    f"lost contact with the Airflow API ({exc}); run {run_id} keeps going",
                    file=sys.stderr,
                )
                return 2
            print(f"Airflow API error ({exc}), retrying", file=sys.stderr, flush=True)
            time.sleep(args.poll_seconds)
            continue
        errors = 0
        if line != last_line:
            print(f"[{time.monotonic() - started:6.0f}s] {state}: {line}", flush=True)
            last_line = line
        if state in FINAL_STATES:
            break
        time.sleep(args.poll_seconds)

    elapsed = time.monotonic() - started
    if state == "success":
        print(f"run {run_id} succeeded in {elapsed:.0f}s")
        print_results(api, run_id)
        return 0
    if state == "failed":
        print(f"run {run_id} failed after {elapsed:.0f}s", file=sys.stderr)
        for name in failed_tasks(task_instances(api, run_id)):
            print(f"  {name}", file=sys.stderr)
        return 1
    print(f"run {run_id} still {state} after {elapsed:.0f}s; it keeps running", file=sys.stderr)
    return 2


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m taxi_pipeline.trigger",
        description=f"Trigger the {DAG_ID} DAG through the Airflow REST API and wait for it.",
    )
    parser.add_argument("--start", type=date.fromisoformat, default=date(2023, 1, 1))
    parser.add_argument(
        "--end", type=date.fromisoformat, default=date(2023, 4, 1), help="exclusive"
    )
    parser.add_argument("--force", action="store_true", help="re-download bronze days")
    parser.add_argument(
        "--quality-warn-only",
        action="store_true",
        help="log quality gate breaches instead of failing the run",
    )
    parser.add_argument("--timeout", type=float, default=3600)
    parser.add_argument("--ready-timeout", type=float, default=300)
    parser.add_argument("--poll-seconds", type=float, default=10)
    parser.add_argument(
        "--api-url", default=os.environ.get("AIRFLOW_API_URL", "http://127.0.0.1:8080/api/v1")
    )
    parser.add_argument(
        "--ui-url", default=os.environ.get("AIRFLOW_UI_URL", "http://localhost:8080")
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    api = AirflowApi(
        args.api_url,
        os.environ.get("AIRFLOW_ADMIN_USER", "admin"),
        os.environ.get("AIRFLOW_ADMIN_PASSWORD", "admin"),
    )
    try:
        return run(args, api)
    except (ApiError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("interrupted; a triggered run keeps going in Airflow", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
