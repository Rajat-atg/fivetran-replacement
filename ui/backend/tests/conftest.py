from __future__ import annotations

import sys
import types
from pathlib import Path


BACKEND_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _ensure_module(name: str) -> types.ModuleType:
    if name in sys.modules:
        return sys.modules[name]
    module = types.ModuleType(name)
    sys.modules[name] = module
    return module


def _install_psycopg2_stubs() -> None:
    try:
        psycopg2 = __import__("psycopg2")
        for exc_name in ("IntegrityError", "OperationalError", "DatabaseError", "Error"):
            if not hasattr(psycopg2, exc_name):
                setattr(psycopg2, exc_name, Exception)
        return
    except Exception:
        pass

    psycopg2 = _ensure_module("psycopg2")
    extras = _ensure_module("psycopg2.extras")
    pool = _ensure_module("psycopg2.pool")
    extensions = _ensure_module("psycopg2.extensions")

    class _DummyConnection:
        pass

    class _DummyExt:
        connection = _DummyConnection

    def _json(v):
        return v

    extras.Json = _json
    extras.RealDictCursor = object
    psycopg2.extras = extras
    psycopg2.extensions = _DummyExt
    psycopg2.connect = lambda *args, **kwargs: object()
    psycopg2.pool = pool
    pool.SimpleConnectionPool = object
    extensions.connection = _DummyConnection
    for exc_name in ("IntegrityError", "OperationalError", "DatabaseError", "Error"):
        setattr(psycopg2, exc_name, Exception)


def _install_google_cloud_stubs() -> None:
    google = _ensure_module("google")
    cloud = _ensure_module("google.cloud")
    api_core = _ensure_module("google.api_core")
    exceptions_mod = _ensure_module("google.api_core.exceptions")
    auth_mod = _ensure_module("google.auth")
    auth_transport = _ensure_module("google.auth.transport")
    auth_transport_requests = _ensure_module("google.auth.transport.requests")

    class _GoogleApiError(Exception):
        pass

    class _AlreadyExists(Exception):
        pass

    class _Conflict(Exception):
        pass

    class _Forbidden(Exception):
        pass

    class _GoogleAPICallError(Exception):
        pass

    class _NotFound(Exception):
        pass

    class _DummyCredentials:
        service_account_email = ""

    def _auth_default(*args, **kwargs):
        return _DummyCredentials(), None

    class _AuthorizedSession:
        def __init__(self, *args, **kwargs):
            pass

    exceptions_mod.GoogleAPIError = _GoogleApiError
    exceptions_mod.AlreadyExists = _AlreadyExists
    exceptions_mod.Conflict = _Conflict
    exceptions_mod.Forbidden = _Forbidden
    exceptions_mod.GoogleAPICallError = _GoogleAPICallError
    exceptions_mod.NotFound = _NotFound
    api_core.exceptions = exceptions_mod
    auth_mod.default = _auth_default

    class _GoogleRequest:
        def __call__(self, *args, **kwargs):
            pass

    auth_transport_requests.AuthorizedSession = _AuthorizedSession
    auth_transport_requests.Request = _GoogleRequest
    auth_transport.requests = auth_transport_requests
    auth_mod.transport = auth_transport

    oauth2 = _ensure_module("google.oauth2")
    id_token_mod = _ensure_module("google.oauth2.id_token")
    id_token_mod.fetch_id_token = lambda *args, **kwargs: "stub-token"
    oauth2.id_token = id_token_mod
    google.oauth2 = oauth2

    secretmanager = _ensure_module("google.cloud.secretmanager")
    bigquery = _ensure_module("google.cloud.bigquery")
    pubsub_v1 = _ensure_module("google.cloud.pubsub_v1")
    scheduler_v1 = _ensure_module("google.cloud.scheduler_v1")
    storage = _ensure_module("google.cloud.storage")
    run_v2 = _ensure_module("google.cloud.run_v2")

    class _SecretClient:
        def access_secret_version(self, *args, **kwargs):
            return types.SimpleNamespace(payload=types.SimpleNamespace(data=b""))

        def create_secret(self, *args, **kwargs):
            return None

        def add_secret_version(self, *args, **kwargs):
            return None

    secretmanager.SecretManagerServiceClient = _SecretClient
    bigquery.Client = lambda *args, **kwargs: types.SimpleNamespace(get_table=lambda *a, **k: None)
    pubsub_v1.PublisherClient = lambda *args, **kwargs: types.SimpleNamespace(get_topic=lambda *a, **k: None)
    scheduler_v1.CloudSchedulerClient = lambda *args, **kwargs: types.SimpleNamespace(
        job_path=lambda *a, **k: "job-path",
        pause_job=lambda **kwargs: types.SimpleNamespace(state=0),
        resume_job=lambda **kwargs: types.SimpleNamespace(state=0),
    )
    scheduler_v1.Job = types.SimpleNamespace(
        State=lambda value: types.SimpleNamespace(name="PAUSED" if value == 0 else str(value))
    )
    storage.Client = lambda *args, **kwargs: None
    run_v2.ServicesClient = lambda *args, **kwargs: None

    cloud.secretmanager = secretmanager
    cloud.bigquery = bigquery
    cloud.pubsub_v1 = pubsub_v1
    cloud.scheduler_v1 = scheduler_v1
    cloud.storage = storage
    cloud.run_v2 = run_v2
    google.auth = auth_mod
    google.cloud = cloud


def _install_db_driver_stubs() -> None:
    for name in ("pymysql", "pymysql.cursors", "pymssql"):
        module = _ensure_module(name)
        if name == "pymysql":
            module.connect = lambda *args, **kwargs: None
        elif name == "pymysql.cursors":
            module.Cursor = object
        elif name == "pymssql":
            module.connect = lambda *args, **kwargs: None


def _install_passlib_stubs() -> None:
    passlib = _ensure_module("passlib")
    context = _ensure_module("passlib.context")

    class _CryptContext:
        def __init__(self, *args, **kwargs):
            pass

        def hash(self, value):
            return f"hashed:{value}"

        def verify(self, plain, hashed):
            return hashed == f"hashed:{plain}"

    context.CryptContext = _CryptContext
    passlib.context = context


def _install_multipart_stubs() -> None:
    multipart = _ensure_module("multipart")
    multipart.__version__ = "0.0-test"
    multipart_sub = _ensure_module("multipart.multipart")
    multipart_sub.parse_options_header = lambda value: ("", {})
    multipart.multipart = multipart_sub


_install_psycopg2_stubs()
_install_google_cloud_stubs()
_install_db_driver_stubs()
_install_passlib_stubs()
_install_multipart_stubs()
