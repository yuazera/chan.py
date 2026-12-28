#!/usr/bin/env python3
"""Sync generated chan reports to Google Drive via Drive API v3 (OAuth refresh token).

Environment variables required:
  GDRIVE_FOLDER_ID      Target parent folder ID (e.g. AI-Skills/chan-results)
  GDRIVE_CLIENT_ID      Google OAuth2 client ID
  GDRIVE_CLIENT_SECRET  Google OAuth2 client secret
  GDRIVE_REFRESH_TOKEN  OAuth2 refresh token with drive.file or drive scope

If any secret is missing, this script logs a clear notice and exits 0 so
GitHub Actions still saves reports/latest/ in the repo and workflow artifacts.
"""

from __future__ import annotations

import argparse
import json
import mimetypes
import os
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, Optional

import requests

TOKEN_URL = "https://oauth2.googleapis.com/token"
DRIVE_FILES_URL = "https://www.googleapis.com/drive/v3/files"
DRIVE_UPLOAD_URL = "https://www.googleapis.com/upload/drive/v3/files"
FOLDER_MIME = "application/vnd.google-apps.folder"
CST = timezone(timedelta(hours=8))

MIME_OVERRIDES = {
    ".md": "text/markdown",
    ".json": "application/json",
    ".html": "text/html",
    ".txt": "text/plain",
    ".png": "image/png",
    ".zip": "application/zip",
}


def guess_mime(path: Path) -> str:
    ext = path.suffix.lower()
    if ext in MIME_OVERRIDES:
        return MIME_OVERRIDES[ext]
    mt, _ = mimetypes.guess_type(str(path))
    return mt or "application/octet-stream"


def get_access_token(client_id: str, client_secret: str, refresh_token: str) -> str:
    resp = requests.post(
        TOKEN_URL,
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "grant_type": "refresh_token",
        },
        timeout=30,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"OAuth token refresh failed ({resp.status_code}): {resp.text[:300]}")
    data = resp.json()
    token = data.get("access_token")
    if not token:
        raise RuntimeError("OAuth response missing access_token")
    return token


def escape_q(val: str) -> str:
    return val.replace("\\", "\\\\").replace("'", "\\'")


def find_child(session: requests.Session, parent_id: str, name: str, mime_type: Optional[str] = None) -> Optional[str]:
    q_parts = [
        f"'{escape_q(parent_id)}' in parents",
        f"name = '{escape_q(name)}'",
        "trashed = false",
    ]
    if mime_type:
        q_parts.append(f"mimeType = '{mime_type}'")
    resp = session.get(
        DRIVE_FILES_URL,
        params={"q": " and ".join(q_parts), "fields": "files(id,name,mimeType)", "pageSize": 10},
        timeout=30,
    )
    resp.raise_for_status()
    files = resp.json().get("files", [])
    return files[0]["id"] if files else None


def ensure_folder(session: requests.Session, parent_id: str, name: str) -> str:
    existing = find_child(session, parent_id, name, FOLDER_MIME)
    if existing:
        return existing
    resp = session.post(
        DRIVE_FILES_URL,
        json={"name": name, "mimeType": FOLDER_MIME, "parents": [parent_id]},
        params={"fields": "id"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()["id"]


def upload_or_update(session: requests.Session, parent_id: str, file_path: Path, dry_run: bool = False) -> Dict[str, str]:
    mime = guess_mime(file_path)
    existing_id = find_child(session, parent_id, file_path.name)
    if dry_run:
        return {"name": file_path.name, "action": "update" if existing_id else "create", "id": existing_id or "<new>"}

    content = file_path.read_bytes()
    boundary = "===chan_gdrive_sync_boundary==="

    if existing_id:
        metadata = {"name": file_path.name, "mimeType": mime}
        url = f"{DRIVE_UPLOAD_URL}/{existing_id}"
        method = "PATCH"
    else:
        metadata = {"name": file_path.name, "mimeType": mime, "parents": [parent_id]}
        url = DRIVE_UPLOAD_URL
        method = "POST"

    body = (
        f"--{boundary}\r\n"
        f"Content-Type: application/json; charset=UTF-8\r\n\r\n"
        f"{json.dumps(metadata, ensure_ascii=False)}\r\n"
        f"--{boundary}\r\n"
        f"Content-Type: {mime}\r\n\r\n"
    ).encode("utf-8") + content + f"\r\n--{boundary}--\r\n".encode("utf-8")

    resp = session.request(
        method,
        url,
        params={"uploadType": "multipart", "fields": "id,name,webViewLink"},
        headers={"Content-Type": f"multipart/related; boundary={boundary}"},
        data=body,
        timeout=60,
    )
    resp.raise_for_status()
    info = resp.json()
    return {
        "name": info["name"],
        "action": "update" if existing_id else "create",
        "id": info["id"],
        "url": info.get("webViewLink", ""),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync reports/ to Google Drive")
    parser.add_argument("--reports-dir", default="reports", help="Reports root directory")
    parser.add_argument("--mode", default="daily_15m", help="Run mode label for archive folder")
    parser.add_argument("--skip-archive", action="store_true", help="Only sync latest/")
    parser.add_argument("--dry-run", action="store_true", help="Check target actions without uploading")
    args = parser.parse_args()

    folder_id = os.environ.get("GDRIVE_FOLDER_ID", "").strip()
    client_id = os.environ.get("GDRIVE_CLIENT_ID", "").strip()
    client_secret = os.environ.get("GDRIVE_CLIENT_SECRET", "").strip()
    refresh_token = os.environ.get("GDRIVE_REFRESH_TOKEN", "").strip()

    missing = [
        k for k, v in [
            ("GDRIVE_FOLDER_ID", folder_id),
            ("GDRIVE_CLIENT_ID", client_id),
            ("GDRIVE_CLIENT_SECRET", client_secret),
            ("GDRIVE_REFRESH_TOKEN", refresh_token),
        ] if not v
    ]
    if missing:
        print(
            f"[gdrive_sync] SKIP: Missing environment variables: {', '.join(missing)}. "
            "Configure them in GitHub Secrets to enable automatic Google Drive sync. "
            "See docs/GDRIVE_ACTIONS_SETUP.md."
        )
        return 0

    latest_dir = Path(args.reports_dir) / "latest"
    if not latest_dir.is_dir():
        print(f"[gdrive_sync] ERROR: {latest_dir} does not exist.", file=sys.stderr)
        return 1

    files = sorted([p for p in latest_dir.iterdir() if p.is_file()])
    if not files:
        print(f"[gdrive_sync] SKIP: No files found in {latest_dir}.")
        return 0

    access_token = get_access_token(client_id, client_secret, refresh_token)
    session = requests.Session()
    session.headers.update({"Authorization": f"Bearer {access_token}"})

    print(f"[gdrive_sync] Target Drive folder ID: {folder_id}")
    latest_folder_id = ensure_folder(session, folder_id, "latest")
    print(f"[gdrive_sync] Syncing {len(files)} files into latest/ ({latest_folder_id})...")
    for fp in files:
        res = upload_or_update(session, latest_folder_id, fp, dry_run=args.dry_run)
        print(f"  - {res['action'].upper():6s} {res['name']} ({res['id']})")

    if not args.skip_archive:
        archive_root_id = ensure_folder(session, folder_id, "archive")
        date_tag = datetime.now(CST).strftime("%Y-%m-%d")
        archive_name = f"{date_tag}_{args.mode}"
        archive_folder_id = ensure_folder(session, archive_root_id, archive_name)
        print(f"[gdrive_sync] Archiving {len(files)} files into archive/{archive_name}/ ({archive_folder_id})...")
        for fp in files:
            res = upload_or_update(session, archive_folder_id, fp, dry_run=args.dry_run)
            print(f"  - {res['action'].upper():6s} {res['name']} ({res['id']})")

    print("[gdrive_sync] Done.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
