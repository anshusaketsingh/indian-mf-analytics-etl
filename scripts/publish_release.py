#!/usr/bin/env python3
"""Publish ETL parquet outputs to the rolling `latest-data` GitHub Release."""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

TAG = "latest-data"
ASSETS = (
    "Indian_MF_Analytics_NAV.parquet",
    "MutualFund_Metadata.parquet",
    "Indian_Sensex_Holiday.parquet",
    "manifest.json",
)
API_ROOT = "https://api.github.com"
UPLOAD_ROOT = "https://uploads.github.com"


def _token() -> str:
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if not token:
        raise SystemExit("GH_TOKEN / GITHUB_TOKEN is required to publish the release.")
    return token


def _repo() -> str:
    repo = os.environ.get("GITHUB_REPOSITORY")
    if not repo or "/" not in repo:
        raise SystemExit("GITHUB_REPOSITORY must be set to owner/name.")
    return repo


def _request(method: str, url: str, token: str, data: bytes | None = None, content_type: str | None = None, retries: int = 4):
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "indian-mf-analytics-etl",
    }
    if content_type:
        headers["Content-Type"] = content_type
    last_error = None
    for attempt in range(retries):
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=180) as resp:
                body = resp.read()
                return resp.status, body
        except urllib.error.HTTPError as exc:
            body = exc.read()
            last_error = f"HTTP {exc.code} {method} {url}: {body.decode('utf-8', errors='replace')}"
            if exc.code in {404, 422} and method == "GET":
                return exc.code, body
            if exc.code < 500 and exc.code != 429:
                raise RuntimeError(last_error) from exc
        except Exception as exc:
            last_error = f"{method} {url} failed: {exc}"
        time.sleep(1.5 * (2 ** attempt))
    raise RuntimeError(last_error or f"{method} {url} failed")


def _release_notes(manifest: dict) -> str:
    files = manifest.get("files", {})
    return (
        "Automated star-schema Parquet export from Indian Mutual Fund Analytics ETL.\n\n"
        f"- **Updated (UTC):** {manifest.get('updated_at_utc')}\n"
        f"- **Latest NAV Date:** {manifest.get('latest_nav_date')}\n"
        f"- **NAV Rows:** {files.get('nav', {}).get('rows', 0):,}\n"
        f"- **Mutual Funds:** {files.get('metadata', {}).get('rows', 0):,}\n"
        f"- **Market Holidays:** {files.get('holidays', {}).get('rows', 0):,}\n"
    )


def main() -> None:
    output_dir = Path(os.environ.get("OUTPUT_DIR", "output"))
    missing = [name for name in ASSETS if not (output_dir / name).is_file() or (output_dir / name).stat().st_size == 0]
    if missing:
        raise SystemExit(f"Cannot publish release; missing output file(s): {', '.join(missing)}")

    manifest = json.loads((output_dir / "manifest.json").read_text(encoding="utf-8"))
    token = _token()
    repo = _repo()
    notes = _release_notes(manifest)

    status, body = _request("GET", f"{API_ROOT}/repos/{repo}/releases/tags/{TAG}", token)
    if status == 404:
        payload = json.dumps(
            {
                "tag_name": TAG,
                "name": "Latest Mutual Fund Data",
                "body": notes,
                "draft": False,
                "prerelease": False,
            }
        ).encode("utf-8")
        _, body = _request(
            "POST",
            f"{API_ROOT}/repos/{repo}/releases",
            token,
            data=payload,
            content_type="application/json",
        )
        release = json.loads(body.decode("utf-8"))
        print(f"Created release {TAG}")
    else:
        release = json.loads(body.decode("utf-8"))
        print(f"Updating existing release {TAG}")

    release_id = release["id"]
    existing = {asset["name"]: asset for asset in release.get("assets", [])}

    for name in ASSETS:
        path = output_dir / name
        if name in existing:
            _request("DELETE", f"{API_ROOT}/repos/{repo}/releases/assets/{existing[name]['id']}", token)
            print(f"Deleted previous asset {name}")
        upload_url = (
            f"{UPLOAD_ROOT}/repos/{repo}/releases/{release_id}/assets"
            f"?name={urllib.parse.quote(name)}"
        )
        content_type = "application/json" if name.endswith(".json") else "application/octet-stream"
        _request("POST", upload_url, token, data=path.read_bytes(), content_type=content_type, retries=5)
        print(f"Uploaded {name} ({path.stat().st_size:,} bytes)")

    patch = json.dumps({"name": "Latest Mutual Fund Data", "body": notes, "draft": False}).encode("utf-8")
    _request(
        "PATCH",
        f"{API_ROOT}/repos/{repo}/releases/{release_id}",
        token,
        data=patch,
        content_type="application/json",
    )
    print(f"Published {TAG}: latest NAV {manifest.get('latest_nav_date')}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Release publish failed: {exc}", file=sys.stderr)
        sys.exit(1)
