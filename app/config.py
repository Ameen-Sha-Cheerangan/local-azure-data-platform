"""
Azure configuration.

Every value comes from an environment variable (or a local .env file).
The defaults point at the local emulators (Azurite + Cosmos DB emulator),
so the app runs out of the box. To use real Azure, set the same variables
to your storage account connection string and Cosmos account endpoint/key.
"""

import os
from dataclasses import dataclass
from functools import lru_cache

try:  # optional: load .env if python-dotenv is installed
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# Well-known, public emulator credentials (NOT secrets) - see Microsoft docs.
AZURITE_CONNECTION_STRING = (
    "DefaultEndpointsProtocol=http;"
    "AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
)
COSMOS_EMULATOR_KEY = (
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
)


@dataclass(frozen=True)
class Settings:
    # Blob Storage
    storage_connection_string: str
    uploads_container: str
    bronze_container: str
    silver_container: str
    gold_container: str
    # Cosmos DB
    cosmos_endpoint: str
    cosmos_key: str
    cosmos_database: str
    cosmos_bronze_container: str
    cosmos_silver_container: str
    cosmos_gold_container: str
    cosmos_jobs_container: str
    cosmos_users_container: str
    # API
    max_upload_mb: int
    # Auth / RBAC
    jwt_secret: str
    token_ttl_minutes: int
    bootstrap_admin_username: str
    bootstrap_admin_password: str


@lru_cache
def get_settings() -> Settings:
    env = os.getenv
    return Settings(
        storage_connection_string=env("AZURE_STORAGE_CONNECTION_STRING", AZURITE_CONNECTION_STRING),
        uploads_container=env("BLOB_UPLOADS_CONTAINER", "uploads"),
        bronze_container=env("BLOB_BRONZE_CONTAINER", "bronze"),
        silver_container=env("BLOB_SILVER_CONTAINER", "silver"),
        gold_container=env("BLOB_GOLD_CONTAINER", "gold"),
        cosmos_endpoint=env("COSMOS_ENDPOINT", "http://localhost:8081"),
        cosmos_key=env("COSMOS_KEY", COSMOS_EMULATOR_KEY),
        cosmos_database=env("COSMOS_DATABASE", "day2_lab"),
        cosmos_bronze_container=env("COSMOS_BRONZE_CONTAINER", "bronze_rows"),
        cosmos_silver_container=env("COSMOS_SILVER_CONTAINER", "silver_rows"),
        cosmos_gold_container=env("COSMOS_CONTAINER", "gold_demand_summary"),
        cosmos_jobs_container=env("COSMOS_JOBS_CONTAINER", "ingestion_jobs"),
        cosmos_users_container=env("COSMOS_USERS_CONTAINER", "users"),
        max_upload_mb=int(env("MAX_UPLOAD_MB", "50")),
        # Dev-only defaults. Set real values in .env for anything shared.
        jwt_secret=env("JWT_SECRET", "dev-only-change-me"),
        token_ttl_minutes=int(env("TOKEN_TTL_MINUTES", "60")),
        bootstrap_admin_username=env("BOOTSTRAP_ADMIN_USERNAME", "admin"),
        bootstrap_admin_password=env("BOOTSTRAP_ADMIN_PASSWORD", "admin123"),
    )
