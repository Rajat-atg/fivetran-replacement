from __future__ import annotations

from types import SimpleNamespace

import pytest
from google.api_core.exceptions import NotFound

from app.services.storage_manager import ensure_source_bucket, list_project_buckets


def test_ensure_source_bucket_existing(monkeypatch):
    class FakeBucket:
        def __init__(self, name):
            self.name = name

        def reload(self):
            return None

    class FakeClient:
        def __init__(self, project):
            self.project = project

        def bucket(self, name):
            return FakeBucket(name)

    monkeypatch.setattr("app.services.storage_manager.storage.Client", FakeClient)
    result = ensure_source_bucket(project_id="p1", location="us-central1", bucket_name="my-bucket")
    assert result == {"bucket_name": "my-bucket", "created": False}


def test_ensure_source_bucket_invalid_name():
    with pytest.raises(ValueError):
        ensure_source_bucket(project_id="p1", location="us-central1", bucket_name="invalid@name")


def test_ensure_source_bucket_create_when_missing(monkeypatch):
    created = {"called": False}

    class FakeBucket:
        def __init__(self, name):
            self.name = name
            self.iam_configuration = SimpleNamespace(uniform_bucket_level_access_enabled=False)
            self.location = None
            self.storage_class = None

        def reload(self):
            raise NotFound("missing")

    class FakeClient:
        def __init__(self, project):
            self.project = project

        def bucket(self, name):
            return FakeBucket(name)

        def create_bucket(self, bucket, project, location):
            created["called"] = True
            return bucket

    monkeypatch.setattr("app.services.storage_manager.storage.Client", FakeClient)
    result = ensure_source_bucket(project_id="p1", location="us-central1", bucket_name="my-bucket")
    assert created["called"] is True
    assert result["created"] is True


def test_list_project_buckets(monkeypatch):
    class FakeBucket:
        def __init__(self, name, location, storage_class):
            self.name = name
            self.location = location
            self.storage_class = storage_class

    class FakeClient:
        def __init__(self, project):
            self.project = project

        def list_buckets(self, project):
            assert project == "p1"
            return [
                FakeBucket("z-bucket", "US", "STANDARD"),
                FakeBucket("a-bucket", "EU", "NEARLINE"),
            ]

    monkeypatch.setattr("app.services.storage_manager.storage.Client", FakeClient)

    result = list_project_buckets(project_id="p1")
    assert result == [
        {"name": "a-bucket", "location": "EU", "storage_class": "NEARLINE"},
        {"name": "z-bucket", "location": "US", "storage_class": "STANDARD"},
    ]


def test_list_project_buckets_prefix_filter(monkeypatch):
    class FakeBucket:
        def __init__(self, name):
            self.name = name
            self.location = "US"
            self.storage_class = "STANDARD"

    class FakeClient:
        def __init__(self, project):
            self.project = project

        def list_buckets(self, project):
            return [FakeBucket("data-raw"), FakeBucket("logs"), FakeBucket("data-processed")]

    monkeypatch.setattr("app.services.storage_manager.storage.Client", FakeClient)

    result = list_project_buckets(project_id="p1", prefix="data-")
    assert [item["name"] for item in result] == ["data-processed", "data-raw"]
