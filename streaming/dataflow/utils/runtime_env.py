"""Runtime environment helpers for Dataflow worker DoFns."""
import os


def configure_runtime_env(
    pg_host: str,
    pg_db: str,
    pg_user: str,
    pg_password_secret_id: str,
    dq_project: str,
    dq_dataset: str,
    contract_failure_refresh_seconds: str = "",
    pg_port: str = "5432",  # ADD THIS

) -> None:
    os.environ["PG_HOST"] = pg_host
    os.environ["PG_DB"] = pg_db
    os.environ["PG_USER"] = pg_user
    os.environ["PG_PASSWORD_SECRET_ID"] = pg_password_secret_id
    os.environ["DQ_PROJECT"] = dq_project
    os.environ["DQ_DATASET"] = dq_dataset
    os.environ["PG_PORT"] = pg_port  # ADD THIS

    if contract_failure_refresh_seconds:
        os.environ["CONTRACT_FAILURE_REFRESH_SECONDS"] = str(contract_failure_refresh_seconds)