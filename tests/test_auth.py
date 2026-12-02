"""Authentication + RBAC tests."""

import base64
import json
import time

import pytest

from app.auth import create_token, decode_token, hash_password, verify_password

# ---------------------------------------------------------------
# unit: passwords + tokens
# ---------------------------------------------------------------
def test_password_hash_roundtrip():
    stored = hash_password("correct horse")
    assert stored.startswith("pbkdf2_sha256$")
    assert "correct horse" not in stored
    assert verify_password("correct horse", stored)
    assert not verify_password("wrong", stored)
    assert hash_password("same") != hash_password("same")  # random salt


def test_token_roundtrip_and_tamper():
    token = create_token("alice", "viewer")
    assert decode_token(token)["role"] == "viewer"

    header, payload, sig = token.split(".")
    claims = json.loads(base64.urlsafe_b64decode(payload + "=="))
    claims["role"] = "admin"  # attacker promotes themselves...
    forged_payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=").decode()
    with pytest.raises(ValueError, match="bad signature"):  # ...but can't re-sign
        decode_token(f"{header}.{forged_payload}.{sig}")

    with pytest.raises(ValueError, match="malformed"):
        decode_token("not-a-jwt")


def test_token_expiry(monkeypatch):
    token = create_token("alice", "viewer")
    monkeypatch.setattr(time, "time", lambda: 10**12)  # far future
    with pytest.raises(ValueError, match="expired"):
        decode_token(token)


# ---------------------------------------------------------------
# login
# ---------------------------------------------------------------
def test_login_and_me(anon, role_headers):
    r = anon.get("/auth/me", headers=role_headers["analyst"])
    assert r.status_code == 200
    assert r.json()["username"] == "test-analyst"
    assert r.json()["can_act_as"] == ["viewer", "analyst"]


@pytest.mark.parametrize("username, password", [("admin", "wrong"), ("nobody", "whatever")])
def test_login_rejects_bad_credentials(anon, username, password):
    r = anon.post("/auth/token", data={"username": username, "password": password})
    assert r.status_code == 401
    assert r.json()["detail"] == "incorrect username or password"  # same message for both


def test_no_token_and_bad_token(anon):
    assert anon.get("/jobs").status_code == 401
    r = anon.get("/jobs", headers={"Authorization": "Bearer abc.def.ghi"})
    assert r.status_code == 401
    assert "bad signature" in r.json()["detail"]
    assert r.headers["www-authenticate"] == "Bearer"


def test_public_endpoints_need_no_token(anon):
    assert anon.get("/").status_code == 200
    assert anon.get("/health").status_code == 200


# ---------------------------------------------------------------
# the RBAC matrix: (method, path, minimum role)
# A role at or above the minimum must NOT get 401/403; anything below must get 403.
# ---------------------------------------------------------------
ROLES = ["viewer", "analyst", "ingestor", "admin"]
MATRIX = [
    ("get", "/gold/summary", "viewer"),
    ("get", "/jobs", "viewer"),
    ("get", "/jobs/missing-job", "viewer"),
    ("get", "/files", "analyst"),
    ("get", "/files/missing.txt", "analyst"),
    ("get", "/csv/missing/rows", "analyst"),
    ("get", "/csv/missing/rejected", "analyst"),
    ("get", "/csv/missing/silver", "analyst"),
    ("get", "/gold/missing/ml-features", "analyst"),
    ("post", "/upload", "ingestor"),
    ("post", "/files", "ingestor"),
    ("post", "/csv/ingest", "ingestor"),
    ("post", "/jobs/missing-job/rerun", "ingestor"),
    ("delete", "/files/missing.txt", "admin"),
    ("delete", "/jobs/missing-job", "admin"),
    ("get", "/users", "admin"),
]


@pytest.mark.parametrize("method, path, minimum", MATRIX)
@pytest.mark.parametrize("role", ROLES)
def test_rbac_matrix(anon, role_headers, method, path, minimum, role):
    kwargs = {"headers": role_headers[role]}
    if method == "post" and path in ("/files", "/csv/ingest", "/upload"):
        kwargs["files"] = {"file": ("rbac.txt", b"x", "text/plain")}  # rejected as non-csv on /csv/ingest
    r = getattr(anon, method)(path, **kwargs)

    allowed = ROLES.index(role) >= ROLES.index(minimum)
    if allowed:
        assert r.status_code not in (401, 403), f"{role} should reach {method.upper()} {path}: {r.text}"
    else:
        assert r.status_code == 403, f"{role} should be blocked from {method.upper()} {path}"
        assert f"requires {minimum!r}" in r.json()["detail"]

    if method == "post" and path == "/files" and allowed:
        anon.delete("/files/rbac.txt", headers=role_headers["admin"])


# ---------------------------------------------------------------
# user management (admin)
# ---------------------------------------------------------------
def test_user_lifecycle(anon, role_headers):
    admin = role_headers["admin"]
    body = {"username": "temp-user", "password": "temp-pass-1", "role": "viewer"}
    assert anon.post("/users", json=body, headers=admin).status_code == 201
    assert anon.post("/users", json=body, headers=admin).status_code == 409

    token = anon.post("/auth/token", data={"username": "temp-user", "password": "temp-pass-1"}).json()["access_token"]
    temp = {"Authorization": f"Bearer {token}"}
    assert anon.get("/files", headers=temp).status_code == 403  # viewer

    # promotion takes effect immediately - same token, new role from the DB
    assert anon.patch("/users/temp-user", json={"role": "analyst"}, headers=admin).json()["role"] == "analyst"
    assert anon.get("/files", headers=temp).status_code == 200

    # deletion revokes access immediately, even though the token hasn't expired
    assert anon.delete("/users/temp-user", headers=admin).status_code == 204
    assert anon.get("/jobs", headers=temp).status_code == 401
    assert anon.delete("/users/temp-user", headers=admin).status_code == 404


def test_user_validation_and_self_protection(anon, role_headers):
    admin = role_headers["admin"]
    assert anon.post("/users", json={"username": "x", "password": "long-enough"}, headers=admin).status_code == 422
    assert anon.post("/users", json={"username": "okname", "password": "short"}, headers=admin).status_code == 422
    assert anon.post("/users", json={"username": "okname", "password": "long-enough", "role": "god"},
                     headers=admin).status_code == 422
    assert anon.patch("/users/admin", json={"role": "viewer"}, headers=admin).status_code == 400
    assert anon.delete("/users/admin", headers=admin).status_code == 400


def test_ingest_records_owner(anon, role_headers, sample_csv):
    r = anon.post("/csv/ingest", files={"file": ("s.csv", sample_csv, "text/csv")},
                  params={"run_pipeline": False}, headers=role_headers["ingestor"])
    assert r.status_code == 202
    job = anon.get(f"/jobs/{r.json()['job_id']}", headers=role_headers["viewer"]).json()
    assert job["owner"] == "test-ingestor"
