import http.cookiejar
import json
import os
import urllib.error
import urllib.request
from typing import Any

DEFAULT_SUPERSET_URL = "http://172.197.177.235:8088"
DEFAULT_DASHBOARD_ID = "6a4a35d6-b301-4139-aff6-e9026de4e0d1"
DEFAULT_ALLOWED_DASHBOARD_IDS = {
    "6a4a35d6-b301-4139-aff6-e9026de4e0d1",  # USER BEHAVIOR DASHBOARD
    "193490e8-bcc9-4b8b-999a-c4916984cae2",  # MARKETING SITUATION DASHBOARD
}


class SupersetAuthError(RuntimeError):
    """Raised when Superset refuses authentication or guest token creation."""


def get_allowed_dashboard_ids() -> set[str]:
    """Return the set of embedded dashboard UUIDs allowed for guest token minting."""
    default_id = os.getenv("SUPERSET_DEFAULT_DASHBOARD_ID", DEFAULT_DASHBOARD_ID).strip()
    raw_allowed = os.getenv("SUPERSET_ALLOWED_DASHBOARD_IDS", "").strip()
    if raw_allowed:
        return {item.strip() for item in raw_allowed.split(",") if item.strip()}
    allowed = set(DEFAULT_ALLOWED_DASHBOARD_IDS)
    if default_id:
        allowed.add(default_id)
    return allowed


def resolve_dashboard_id(dashboard_id: str | None) -> str:
    """Resolve and validate target embedded dashboard UUID against allowlist."""
    target = (dashboard_id or os.getenv("SUPERSET_DEFAULT_DASHBOARD_ID", DEFAULT_DASHBOARD_ID)).strip()
    allowed = get_allowed_dashboard_ids()
    if not target or target not in allowed:
        raise PermissionError(f"Dashboard ID '{target}' is not in SUPERSET_ALLOWED_DASHBOARD_IDS.")
    return target


def _request_json(
    opener: urllib.request.OpenerDirector,
    url: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: int = 10,
) -> dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req_headers = {"Accept": "application/json"}
    if payload is not None:
        req_headers["Content-Type"] = "application/json"
    if headers:
        req_headers.update(headers)

    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with opener.open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise SupersetAuthError(f"Superset HTTP {exc.code} at {url}: {body[:300]}") from exc
    except urllib.error.URLError as exc:
        raise SupersetAuthError(f"Cannot reach Superset at {url}: {exc.reason}") from exc


def fetch_guest_token(
    dashboard_id: str | None = None,
    username: str = "guest_viewer",
    first_name: str = "King",
    last_name: str = "Viewer",
) -> dict[str, str]:
    """Authenticate against Superset API and return a short-lived guest token."""
    target_id = resolve_dashboard_id(dashboard_id)
    base_url = os.getenv("SUPERSET_URL", DEFAULT_SUPERSET_URL).rstrip("/")
    admin_user = os.getenv("SUPERSET_USERNAME", "").strip()
    admin_pass = os.getenv("SUPERSET_PASSWORD", "")

    if not admin_user or not admin_pass:
        raise ValueError("Missing SUPERSET_USERNAME or SUPERSET_PASSWORD in environment.")

    cookie_jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cookie_jar))

    login_data = _request_json(
        opener,
        f"{base_url}/api/v1/security/login",
        method="POST",
        payload={
            "username": admin_user,
            "password": admin_pass,
            "provider": "db",
            "refresh": True,
        },
    )
    access_token = login_data.get("access_token")
    if not access_token:
        raise SupersetAuthError("Superset login succeeded but did not return access_token.")

    auth_headers = {"Authorization": f"Bearer {access_token}"}
    csrf_data = _request_json(
        opener,
        f"{base_url}/api/v1/security/csrf_token/",
        method="GET",
        headers=auth_headers,
    )
    csrf_token = csrf_data.get("result")
    if not csrf_token:
        raise SupersetAuthError("Superset did not return CSRF token.")

    guest_data = _request_json(
        opener,
        f"{base_url}/api/v1/security/guest_token/",
        method="POST",
        headers={
            **auth_headers,
            "X-CSRFToken": csrf_token,
            "Referer": f"{base_url}/",
        },
        payload={
            "user": {
                "username": username,
                "first_name": first_name,
                "last_name": last_name,
            },
            "resources": [{"type": "dashboard", "id": target_id}],
            "rls": [],
        },
    )
    token = guest_data.get("token")
    if not token:
        raise SupersetAuthError("Superset did not return guest token.")

    return {
        "token": token,
        "dashboard_id": target_id,
        "superset_url": base_url,
    }
