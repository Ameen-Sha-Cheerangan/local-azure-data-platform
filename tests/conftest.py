"""
Tests run against the real emulators (Azurite + Cosmos DB emulator), but in
separate test containers / a test database that are deleted afterwards, so
they never touch your real data.
"""

import os
from pathlib import Path

import pytest

# Must be set before the app (and its cached settings) are imported.
os.environ.update({
    "BLOB_UPLOADS_CONTAINER": "test-uploads",
    "BLOB_BRONZE_CONTAINER": "test-bronze",
    "BLOB_SILVER_CONTAINER": "test-silver",
    "BLOB_GOLD_CONTAINER": "test-gold",
    "COSMOS_DATABASE": "day2_lab_test",
    "MAX_UPLOAD_MB": "5",
    "JWT_SECRET": "test-secret",
    "BOOTSTRAP_ADMIN_USERNAME": "admin",
    "BOOTSTRAP_ADMIN_PASSWORD": "test-admin-pass",
})

SAMPLE_DIR = Path(__file__).resolve().parent.parent / "sample_data"
ROLE_PASSWORD = "role-pass-123"


def login(c, username, password):
    r = c.post("/auth/token", data={"username": username, "password": password})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


@pytest.fixture(scope="session")
def app_session():
    """Start the app once (runs startup, which creates the bootstrap admin)."""
    from fastapi.testclient import TestClient

    from app.clients import blob_service, cosmos_client
    from app.config import get_settings
    from app.main import app

    with TestClient(app) as c:
        health = c.get("/health")
        if health.status_code != 200:
            pytest.skip(f"emulators not reachable - start Azurite and the Cosmos emulator first: {health.json()}")

        # one user per role, created by the admin through the API
        admin = login(c, "admin", "test-admin-pass")
        headers = {"admin": admin}
        for role in ("viewer", "analyst", "ingestor"):
            r = c.post("/users", json={"username": f"test-{role}", "password": ROLE_PASSWORD, "role": role},
                       headers=admin)
            assert r.status_code in (201, 409), r.text
            headers[role] = login(c, f"test-{role}", ROLE_PASSWORD)

        yield app, headers
        cleanup(blob_service, cosmos_client, get_settings)


@pytest.fixture(scope="session")
def role_headers(app_session):
    """{"viewer": {...Authorization...}, "analyst": ..., "ingestor": ..., "admin": ...}"""
    return app_session[1]


@pytest.fixture(scope="session")
def client(app_session):
    """A client logged in as admin - used by the functional endpoint tests."""
    from fastapi.testclient import TestClient

    app, headers = app_session
    return TestClient(app, headers=headers["admin"])


@pytest.fixture(scope="session")
def anon(app_session):
    """A client with no token."""
    from fastapi.testclient import TestClient

    return TestClient(app_session[0])


def cleanup(blob_service, cosmos_client, get_settings):
    """Delete the test containers and the test database."""
    s = get_settings()
    for name in (s.uploads_container, s.bronze_container, s.silver_container, s.gold_container):
        try:
            blob_service().delete_container(name)
        except Exception:
            pass
    try:
        cosmos_client().delete_database(s.cosmos_database)
    except Exception:
        pass


@pytest.fixture
def sample_csv() -> bytes:
    return (SAMPLE_DIR / "demand_sample.csv").read_bytes()


@pytest.fixture
def errors_csv() -> bytes:
    return (SAMPLE_DIR / "demand_with_errors.csv").read_bytes()
