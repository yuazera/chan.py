#!/usr/bin/env python3
"""Helper script to obtain a Google OAuth2 refresh token for gdrive_sync.py.

Usage (on your local machine with a browser):
  export GDRIVE_CLIENT_ID="your-client-id.apps.googleusercontent.com"
  export GDRIVE_CLIENT_SECRET="your-client-secret"
  python3 scripts/get_gdrive_token.py

This script does NOT contain or persist any credentials. It prints the
refresh_token so you can copy it into GitHub Actions Secrets.
"""

from __future__ import annotations

import os
import secrets
import sys
import urllib.parse
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer

import requests

AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
TOKEN_URL = "https://oauth2.googleapis.com/token"
SCOPE = "https://www.googleapis.com/auth/drive"
REDIRECT_PORT = 8765
REDIRECT_URI = f"http://localhost:{REDIRECT_PORT}/callback"


def main() -> int:
    client_id = os.environ.get("GDRIVE_CLIENT_ID", "").strip()
    client_secret = os.environ.get("GDRIVE_CLIENT_SECRET", "").strip()
    if not client_id:
        client_id = input("请输入 Google OAuth Client ID: ").strip()
    if not client_secret:
        client_secret = input("请输入 Google OAuth Client Secret: ").strip()
    if not client_id or not client_secret:
        print("Client ID 和 Client Secret 不能为空。", file=sys.stderr)
        return 1

    state = secrets.token_urlsafe(16)
    auth_params = {
        "client_id": client_id,
        "redirect_uri": REDIRECT_URI,
        "response_type": "code",
        "scope": SCOPE,
        "access_type": "offline",
        "prompt": "consent",
        "state": state,
    }
    url = f"{AUTH_URL}?{urllib.parse.urlencode(auth_params)}"
    result: dict[str, str] = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            if qs.get("state", [""])[0] != state:
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"State mismatch")
                return
            if "code" in qs:
                result["code"] = qs["code"][0]
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write("授权成功，可关闭此页面回到终端。".encode("utf-8"))
            else:
                result["error"] = qs.get("error", ["unknown"])[0]
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"Authorization failed")

        def log_message(self, fmt, *args):
            pass

    print("请在浏览器中打开以下地址完成授权（会自动尝试打开）：\n")
    print(url)
    print()
    try:
        webbrowser.open(url)
    except Exception:
        pass

    server = HTTPServer(("127.0.0.1", REDIRECT_PORT), Handler)
    server.handle_request()
    server.server_close()

    if "code" not in result:
        print(f"授权未完成: {result}", file=sys.stderr)
        return 1

    resp = requests.post(
        TOKEN_URL,
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "code": result["code"],
            "redirect_uri": REDIRECT_URI,
            "grant_type": "authorization_code",
        },
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()
    refresh_token = data.get("refresh_token")
    if not refresh_token:
        print(f"响应中未包含 refresh_token: {data}", file=sys.stderr)
        return 1

    print("========================================")
    print("GDRIVE_REFRESH_TOKEN =")
    print(refresh_token)
    print("========================================")
    print("请将以上值填入 GitHub 仓库 Settings -> Secrets and variables -> Actions。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
