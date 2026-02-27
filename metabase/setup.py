import os
import sys
import time
import requests
from pathlib import Path

METABASE_URL = "http://localhost:3001"


def load_env():
    env_path = Path(__file__).parent.parent / ".env"
    if not env_path.exists():
        print(f"[ERROR] .env file not found at {env_path}")
        sys.exit(1)
    for line in env_path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, _, value = line.partition("=")
            os.environ.setdefault(key.strip(), value.strip())


def wait_for_metabase(timeout: int = 300):
    print("Waiting for Metabase to be ready", end="", flush=True)
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = requests.get(f"{METABASE_URL}/api/health", timeout=5)
            if r.status_code == 200 and r.json().get("status") == "ok":
                print(" ready!")
                return
        except requests.exceptions.ConnectionError:
            pass
        print(".", end="", flush=True)
        time.sleep(5)
    print()
    print("[ERROR] Metabase did not become ready within the timeout.")
    sys.exit(1)


def is_already_setup() -> bool:
    r = requests.get(f"{METABASE_URL}/api/session/properties", timeout=10)
    r.raise_for_status()
    return r.json().get("setup-token") is None


def initial_setup(admin_email: str, admin_password: str) -> str:
    r = requests.get(f"{METABASE_URL}/api/session/properties", timeout=10)
    r.raise_for_status()
    setup_token = r.json()["setup-token"]

    payload = {
        "token": setup_token,
        "user": {
            "email": admin_email,
            "password": admin_password,
            "first_name": "Admin",
            "last_name": "User",
            "site_name": "GitHub Analytics",
        },
        "prefs": {
            "site_name": "GitHub Analytics",
            "allow_tracking": False,
        },
    }
    r = requests.post(f"{METABASE_URL}/api/setup", json=payload, timeout=30)
    if r.status_code == 403:
        print("[INFO] Admin account already exists, logging in.")
        return get_session_token(admin_email, admin_password)
    if r.status_code not in (200, 201):
        print(f"[ERROR] Setup failed: {r.status_code} {r.text}")
        sys.exit(1)

    print(f"[OK] Admin account created: {admin_email}")
    return r.json().get("id")


def get_session_token(admin_email: str, admin_password: str) -> str:
    r = requests.post(
        f"{METABASE_URL}/api/session",
        json={"username": admin_email, "password": admin_password},
        timeout=10,
    )
    if r.status_code not in (200, 201):
        print(f"[ERROR] Login failed: {r.status_code} {r.text}")
        sys.exit(1)
    return r.json()["id"]


def get_database_id(session_token: str, db_name: str) -> int | None:
    r = requests.get(
        f"{METABASE_URL}/api/database",
        headers={"X-Metabase-Session": session_token},
        timeout=10,
    )
    r.raise_for_status()
    for db in r.json().get("data", []):
        if db["name"] == db_name:
            return db["id"]
    return None


def sync_database(session_token: str, db_id: int):
    requests.post(
        f"{METABASE_URL}/api/database/{db_id}/sync_schema",
        headers={"X-Metabase-Session": session_token},
        timeout=10,
    )
    print(f"[OK] Schema sync triggered.")


def add_motherduck_database(session_token: str, motherduck_token: str):
    db_name = "GitHub Analytics"
    db_id = get_database_id(session_token, db_name)

    if db_id:
        print(f"[SKIP] Database '{db_name}' already connected.")
        sync_database(session_token, db_id)
        return

    payload = {
        "engine": "duckdb",
        "name": db_name,
        "details": {
            "database_file": "md:github_analytics",
            "motherduck_token": motherduck_token,
            "read_only": False,
        },
    }
    r = requests.post(
        f"{METABASE_URL}/api/database",
        json=payload,
        headers={"X-Metabase-Session": session_token},
        timeout=30,
    )
    if r.status_code not in (200, 201):
        print(f"[ERROR] Failed to add database: {r.status_code} {r.text}")
        sys.exit(1)

    db_id = r.json()["id"]
    print(f"[OK] Database '{db_name}' connected to MotherDuck.")
    sync_database(session_token, db_id)


def main():
    load_env()

    admin_email = os.environ.get("MB_ADMIN_EMAIL")
    admin_password = os.environ.get("MB_ADMIN_PASSWORD")
    motherduck_token = os.environ.get("MOTHERDUCK_TOKEN")

    missing = [k for k, v in {
        "MB_ADMIN_EMAIL": admin_email,
        "MB_ADMIN_PASSWORD": admin_password,
        "MOTHERDUCK_TOKEN": motherduck_token,
    }.items() if not v]

    if missing:
        print(f"[ERROR] Missing environment variables: {', '.join(missing)}")
        print("Add them to your .env file and re-run.")
        sys.exit(1)

    wait_for_metabase()

    if is_already_setup():
        print("[INFO] Metabase already set up — skipping initial setup.")
        session_token = get_session_token(admin_email, admin_password)
    else:
        session_token = initial_setup(admin_email, admin_password)

    add_motherduck_database(session_token, motherduck_token)

    print()
    print(f"Setup complete! Metabase: {METABASE_URL}")


if __name__ == "__main__":
    main()
