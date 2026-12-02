import argparse
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests


def load_dotenv_file(env_path: Path) -> None:
    if not env_path.is_file():
        return

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()

        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]

        if key and key not in os.environ:
            os.environ[key] = value


def init_env(explicit_env_file: str | None = None) -> None:
    if explicit_env_file:
        load_dotenv_file(Path(explicit_env_file))
        return

    cwd_env = Path.cwd() / ".env"
    script_env = Path(__file__).resolve().parent / ".env"

    if cwd_env.is_file():
        load_dotenv_file(cwd_env)
    elif script_env.is_file():
        load_dotenv_file(script_env)


def tags_to_dict(query_info: dict[str, Any]) -> dict[str, str]:
    raw_tags = query_info.get("query_tags") or []
    result: dict[str, str] = {}
    if isinstance(raw_tags, list):
        for item in raw_tags:
            if isinstance(item, dict) and "key" in item:
                result[str(item["key"])] = "" if item.get("value") is None else str(item["value"])
    elif isinstance(raw_tags, dict):
        result = {str(k): "" if v is None else str(v) for k, v in raw_tags.items()}
    return result


def ms_to_iso(ms: int | None) -> str:
    if ms is None:
        return "-"
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def fetch_queries(
    host: str,
    token: str,
    lookback_minutes: int = 30,
    max_results: int = 100,
    include_metrics: bool = True,
) -> list[dict[str, Any]]:
    base_url = host.rstrip("/")
    if not base_url.startswith("http"):
        base_url = f"https://{base_url}"

    url = f"{base_url}/api/2.0/sql/history/queries"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    end_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    start_ms = int((datetime.now(timezone.utc) - timedelta(minutes=lookback_minutes)).timestamp() * 1000)

    params: dict[str, Any] = {
        "max_results": min(max_results, 1000),
        "include_metrics": str(include_metrics).lower(),
        "filter_by.query_start_time_range.start_time_ms": start_ms,
        "filter_by.query_start_time_range.end_time_ms": end_ms,
    }

    all_queries: list[dict[str, Any]] = []
    while True:
        resp = requests.get(url, headers=headers, params=params, timeout=30)
        resp.raise_for_status()
        payload = resp.json()

        batch = payload.get("res") or []
        all_queries.extend(batch)

        if not payload.get("has_next_page") or not payload.get("next_page_token"):
            break
        if len(all_queries) >= max_results:
            break

        params = {
            "page_token": payload["next_page_token"],
            "include_metrics": str(include_metrics).lower(),
        }

    return all_queries[:max_results]

def format_table(headers: list[str], rows: list[list[str]]) -> str:
    if not rows:
        return "No matching tagged queries found."

    widths = [
        max(len(headers[i]), *(len(r[i]) for r in rows))
        for i in range(len(headers))
    ]

    def fmt_row(vals: list[str]) -> str:
        return " | ".join(vals[i].ljust(widths[i]) for i in range(len(headers)))

    separator = "-+-".join("-" * w for w in widths)
    lines = [fmt_row(headers), separator]
    lines.extend(fmt_row(r) for r in rows)
    return "\n".join(lines)

def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect Databricks query tags via Query History REST API.")
    parser.add_argument("--env-file", default=None, help="Path to a .env file (defaults to ./.env)")
    parser.add_argument("--invocation-id", default=None, help="Filter by dbt_invocation_id")
    parser.add_argument("--model", default=None, help="Filter by dbt_model tag value")
    parser.add_argument("--target", default=None, help="Filter by dbt_target tag value")
    parser.add_argument("--minutes", type=int, default=30, help="Lookback window in minutes (default: 30)")
    parser.add_argument("--max-results", type=int, default=100, help="Max queries to inspect (default: 100)")
    parser.add_argument("--any-dbt-tag", action="store_true", help="Include any query with at least one query tag")
    args = parser.parse_args()

    init_env(args.env_file)

    invocation_id = args.invocation_id or os.getenv("DBT_INVOCATION_ID")
    host = os.getenv("DATABRICKS_HOST")
    token = os.getenv("DATABRICKS_TOKEN")

    if not host or not token:
        raise SystemExit("Missing DATABRICKS_HOST or DATABRICKS_TOKEN in environment or .env file.")

    queries = fetch_queries(
        host=host,
        token=token,
        lookback_minutes=args.minutes,
        max_results=args.max_results,
        include_metrics=True,
    )

    matched = 0
    headers = [
        "Start (UTC)",
        "Query ID",
        "Status",
        "Duration (ms)",
        "Target",
        "Model",
        "Invocation ID",
    ]
    rows: list[list[str]] = []

    for q in queries:
        tags = tags_to_dict(q)
        if not tags:
            continue

        if invocation_id and tags.get("dbt_invocation_id") != invocation_id:
            continue
        if args.model and tags.get("dbt_model") != args.model:
            continue
        if args.target and tags.get("dbt_target") != args.target:
            continue
        if not (invocation_id or args.model or args.target or args.any_dbt_tag):
            if "dbt_model" not in tags and "dbt_invocation_id" not in tags:
                continue

        duration_ms = (q.get("metrics") or {}).get("total_time_ms")
        rows.append([
            ms_to_iso(q.get("query_start_time_ms")),
            str(q.get("query_id") or "-"),
            str(q.get("status") or "-"),
            "-" if duration_ms is None else str(duration_ms),
            tags.get("dbt_target") or "-",
            tags.get("dbt_model") or "-",
            tags.get("dbt_invocation_id") or "-",
        ])

    print()
    print(format_table(headers, rows))
    print(f"\nMatched {len(rows)} tagged queries out of {len(queries)} inspected.")

if __name__ == "__main__":
    main()