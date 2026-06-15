from __future__ import annotations

import hashlib
import re
import uuid

from google.api_core.exceptions import Conflict, NotFound
from google.cloud import storage


_BUCKET_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$")


def _normalize_prefix(prefix: str) -> str:
    cleaned = re.sub(r"[^a-z0-9-]", "-", prefix.lower()).strip("-")
    cleaned = re.sub(r"-+", "-", cleaned)
    return cleaned or "streaming-source"


def _generate_bucket_name(project_id: str, prefix: str) -> str:
    # Keep name globally unique while ensuring conservative length/format.
    project_part = _normalize_prefix(project_id)[:20]
    prefix_part = _normalize_prefix(prefix)[:24]

    # Avoid redundant project-id repetition in generated names.
    if prefix_part.startswith(f"{project_part}-"):
        prefix_part = prefix_part[len(project_part) + 1 :]
    if not prefix_part:
        prefix_part = "streaming-source"

    random_part = uuid.uuid4().hex[:8]
    digest_part = hashlib.sha1(f"{project_id}:{prefix}:{random_part}".encode("utf-8")).hexdigest()[:8]
    name = f"{project_part}-{prefix_part}-{digest_part}"
    return name[:63].strip("-")


def ensure_source_bucket(
    *,
    project_id: str,
    location: str,
    bucket_name: str | None,
    prefix: str = "streaming-source",
) -> dict[str, str | bool]:
    client = storage.Client(project=project_id)

    target_name = (bucket_name or "").strip().lower()
    created = False

    if target_name:
        if not _BUCKET_NAME_RE.match(target_name):
            raise ValueError(
                "Invalid bucket_name. Must match GCS naming constraints: "
                "3-63 chars, lowercase letters/numbers/dot/hyphen/underscore."
            )
        bucket = client.bucket(target_name)
        try:
            bucket.reload()
            return {"bucket_name": target_name, "created": False}
        except NotFound:
            pass
    else:
        target_name = _generate_bucket_name(project_id, prefix)

    bucket = client.bucket(target_name)
    bucket.location = location
    bucket.storage_class = "STANDARD"
    bucket.iam_configuration.uniform_bucket_level_access_enabled = True

    try:
        client.create_bucket(bucket, project=project_id, location=location)
        created = True
    except Conflict as exc:
        # If auto-generated name collided globally, retry once.
        if bucket_name:
            raise ValueError(
                f"Bucket '{target_name}' already exists and is not accessible from this project."
            ) from exc
        target_name = _generate_bucket_name(project_id, prefix)
        bucket = client.bucket(target_name)
        bucket.location = location
        bucket.storage_class = "STANDARD"
        bucket.iam_configuration.uniform_bucket_level_access_enabled = True
        client.create_bucket(bucket, project=project_id, location=location)
        created = True

    return {"bucket_name": target_name, "created": created}


def list_project_buckets(
    *,
    project_id: str,
    prefix: str | None = None,
) -> list[dict[str, str | None]]:
    client = storage.Client(project=project_id)
    matched: list[dict[str, str | None]] = []
    normalized_prefix = (prefix or "").strip().lower()

    for bucket in client.list_buckets(project=project_id):
        bucket_name = getattr(bucket, "name", "")
        if not bucket_name:
            continue
        if normalized_prefix and not bucket_name.lower().startswith(normalized_prefix):
            continue
        matched.append(
            {
                "name": bucket_name,
                "location": getattr(bucket, "location", None),
                "storage_class": getattr(bucket, "storage_class", None),
            }
        )

    matched.sort(key=lambda item: item["name"] or "")
    return matched
