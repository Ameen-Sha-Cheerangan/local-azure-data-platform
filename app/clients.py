"""Shared Azure Blob Storage and Cosmos DB clients (created once, reused)."""

from functools import lru_cache

from azure.core.exceptions import ResourceExistsError
from azure.cosmos import ContainerProxy, CosmosClient, DatabaseProxy, PartitionKey
from azure.storage.blob import BlobServiceClient, ContainerClient

from app.config import get_settings


# ---------------------------------------------------------------
# Blob Storage
# ---------------------------------------------------------------
@lru_cache
def blob_service() -> BlobServiceClient:
    # fewer retries + short connect timeout: an unreachable account fails in seconds, not minutes
    return BlobServiceClient.from_connection_string(
        get_settings().storage_connection_string, retry_total=3, connection_timeout=5
    )


@lru_cache
def blob_container(name: str) -> ContainerClient:
    container = blob_service().get_container_client(name)
    try:
        container.create_container()
    except ResourceExistsError:
        pass
    return container


# ---------------------------------------------------------------
# Cosmos DB
# ---------------------------------------------------------------
@lru_cache
def cosmos_client() -> CosmosClient:
    s = get_settings()
    # endpoint discovery off: the emulator only answers on the address we give it
    return CosmosClient(s.cosmos_endpoint, credential=s.cosmos_key, enable_endpoint_discovery=False)


@lru_cache
def cosmos_database() -> DatabaseProxy:
    return cosmos_client().create_database_if_not_exists(id=get_settings().cosmos_database)


@lru_cache
def cosmos_container(name: str, partition_key_path: str) -> ContainerProxy:
    return cosmos_database().create_container_if_not_exists(
        id=name, partition_key=PartitionKey(path=partition_key_path)
    )


def bronze_rows() -> ContainerProxy:
    # one partition per uploaded file -> all rows of a file can be written in batches
    return cosmos_container(get_settings().cosmos_bronze_container, "/upload_id")


def silver_rows() -> ContainerProxy:
    return cosmos_container(get_settings().cosmos_silver_container, "/upload_id")


def gold_summary() -> ContainerProxy:
    return cosmos_container(get_settings().cosmos_gold_container, "/product_id")


def jobs() -> ContainerProxy:
    return cosmos_container(get_settings().cosmos_jobs_container, "/id")


def users() -> ContainerProxy:
    return cosmos_container(get_settings().cosmos_users_container, "/id")
