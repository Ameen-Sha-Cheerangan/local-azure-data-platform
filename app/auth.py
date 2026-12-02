"""
Authentication (who are you?) + RBAC (what may you do?).

Flow
  1. POST /auth/token with username + password
  2. password checked against a salted PBKDF2 hash stored in Cosmos "users"
  3. server returns a signed JWT:  header.payload.signature
  4. client sends  Authorization: Bearer <token>  on every request
  5. require_role("ingestor") verifies the signature + expiry, loads the user,
     and allows the request only if the user's role is high enough

Roles are ordered - each includes everything below it:
  viewer < analyst < ingestor < admin
"""

import base64
import hashlib
import hmac
import json
import re
import secrets
import time
from typing import Literal

from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from pydantic import BaseModel, Field

from app.clients import users
from app.config import get_settings

ROLES = ["viewer", "analyst", "ingestor", "admin"]
Role = Literal["viewer", "analyst", "ingestor", "admin"]
ROLE_RANK = {role: rank for rank, role in enumerate(ROLES)}

USERNAME_PATTERN = r"^[a-z0-9_.-]{3,32}$"
PBKDF2_ITERATIONS = 200_000


# ---------------------------------------------------------------
# Passwords: never stored, only a salted slow hash
# ---------------------------------------------------------------
def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${b64(salt)}${b64(digest)}"


def verify_password(password: str, stored: str) -> bool:
    try:
        _, iterations, salt, digest = stored.split("$")
        candidate = hashlib.pbkdf2_hmac("sha256", password.encode(), unb64(salt), int(iterations))
        return hmac.compare_digest(candidate, unb64(digest))
    except ValueError:
        return False


# ---------------------------------------------------------------
# JWT (HS256), written out by hand so every step is visible
# ---------------------------------------------------------------
def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def sign(message: str) -> str:
    return b64(hmac.new(get_settings().jwt_secret.encode(), message.encode(), hashlib.sha256).digest())


def create_token(username: str, role: str) -> str:
    now = int(time.time())
    header = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    payload = b64(json.dumps({
        "sub": username,
        "role": role,
        "iat": now,
        "exp": now + get_settings().token_ttl_minutes * 60,
    }).encode())
    return f"{header}.{payload}.{sign(f'{header}.{payload}')}"


def decode_token(token: str) -> dict:
    """Return the payload, or raise ValueError if the token is forged, malformed or expired."""
    try:
        header, payload, signature = token.split(".")
    except ValueError:
        raise ValueError("malformed token")
    if not hmac.compare_digest(signature, sign(f"{header}.{payload}")):
        raise ValueError("bad signature")
    try:
        claims = json.loads(unb64(payload))
    except (ValueError, UnicodeDecodeError):
        raise ValueError("malformed payload")
    if claims.get("exp", 0) < time.time():
        raise ValueError("token expired")
    return claims


# ---------------------------------------------------------------
# User store (Cosmos container "users", partition key /id = username)
# ---------------------------------------------------------------
def public(user: dict) -> dict:
    return {"username": user["id"], "role": user["role"], "created_at": user.get("created_at")}


def get_user(username: str) -> dict | None:
    try:
        return users().read_item(item=username, partition_key=username)
    except ResourceNotFoundError:
        return None


def create_user(username: str, password: str, role: str) -> dict:
    doc = {
        "id": username,
        "role": role,
        "password_hash": hash_password(password),
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    users().create_item(doc)  # raises ResourceExistsError on a duplicate
    return doc


def ensure_bootstrap_admin() -> None:
    """Create the first admin so somebody can log in and create everyone else."""
    s = get_settings()
    if get_user(s.bootstrap_admin_username) is None:
        try:
            create_user(s.bootstrap_admin_username, s.bootstrap_admin_password, "admin")
        except ResourceExistsError:
            pass


# ---------------------------------------------------------------
# FastAPI dependencies
# ---------------------------------------------------------------
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token", auto_error=False)


def unauthorized(detail: str) -> HTTPException:
    return HTTPException(status.HTTP_401_UNAUTHORIZED, detail, headers={"WWW-Authenticate": "Bearer"})


def current_user(token: str | None = Depends(oauth2_scheme)) -> dict:
    """401 unless the request carries a valid token for a user that still exists."""
    if not token:
        raise unauthorized("not authenticated - log in at POST /auth/token")
    try:
        claims = decode_token(token)
    except ValueError as e:
        raise unauthorized(f"invalid token: {e}")
    user = get_user(claims["sub"])
    if user is None:
        raise unauthorized("user no longer exists")
    # The role comes from the database, not the token, so a role change or
    # deletion takes effect immediately instead of when the token expires.
    return public(user)


def require_role(minimum: Role):
    """Dependency factory: Depends(require_role("ingestor")) -> 403 if the role is too low."""

    def check(user: dict = Depends(current_user)) -> dict:
        if ROLE_RANK[user["role"]] < ROLE_RANK[minimum]:
            raise HTTPException(
                status.HTTP_403_FORBIDDEN,
                f"role {user['role']!r} cannot do this - requires {minimum!r} or higher",
            )
        return user

    return check


# ---------------------------------------------------------------
# Routes: login + user management (admin only)
# ---------------------------------------------------------------
router = APIRouter()


class NewUser(BaseModel):
    username: str = Field(pattern=USERNAME_PATTERN, examples=["alice"])
    password: str = Field(min_length=8, examples=["s3cret-pass"])
    role: Role = "viewer"


class RoleChange(BaseModel):
    role: Role


@router.post("/auth/token", tags=["auth"])
def login(form: OAuth2PasswordRequestForm = Depends()):
    """Exchange username + password for a bearer token (form fields, OAuth2 style)."""
    user = get_user(form.username)
    # same message for unknown user and wrong password: don't reveal which usernames exist
    if user is None or not verify_password(form.password, user["password_hash"]):
        raise unauthorized("incorrect username or password")
    return {
        "access_token": create_token(user["id"], user["role"]),
        "token_type": "bearer",
        "expires_in": get_settings().token_ttl_minutes * 60,
        "role": user["role"],
    }


@router.get("/auth/me", tags=["auth"])
def me(user: dict = Depends(current_user)):
    return {**user, "can_act_as": ROLES[: ROLE_RANK[user["role"]] + 1]}


@router.get("/users", tags=["users (admin)"])
def list_users(_: dict = Depends(require_role("admin"))):
    return [public(u) for u in users().read_all_items()]


@router.post("/users", status_code=201, tags=["users (admin)"])
def add_user(body: NewUser, _: dict = Depends(require_role("admin"))):
    try:
        return public(create_user(body.username, body.password, body.role))
    except ResourceExistsError:
        raise HTTPException(409, f"user {body.username!r} already exists")


@router.patch("/users/{username}", tags=["users (admin)"])
def change_role(username: str, body: RoleChange, admin: dict = Depends(require_role("admin"))):
    if username == admin["username"]:
        raise HTTPException(400, "you cannot change your own role (avoids locking out the last admin)")
    user = get_user(username)
    if user is None:
        raise HTTPException(404, f"user {username!r} not found")
    user["role"] = body.role
    users().replace_item(item=username, body=user)
    return public(user)


@router.delete("/users/{username}", status_code=204, tags=["users (admin)"])
def delete_user(username: str, admin: dict = Depends(require_role("admin"))):
    if username == admin["username"]:
        raise HTTPException(400, "you cannot delete yourself")
    try:
        users().delete_item(item=username, partition_key=username)
    except ResourceNotFoundError:
        raise HTTPException(404, f"user {username!r} not found")
