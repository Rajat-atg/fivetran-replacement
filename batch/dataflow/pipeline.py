"""Dataflow Flex Template entrypoint for batch JDBC extraction.

This custom template accepts a Secret Manager reference instead of a plaintext
password. The worker resolves credentials at runtime, executes the source
query, and writes the results to the BigQuery staging table.
"""

from __future__ import annotations

import argparse
import logging
from typing import Any

import apache_beam as beam
from apache_beam.io.gcp.bigquery import (
    BigQueryDisposition,
    SCHEMA_AUTODETECT,
    WriteToBigQuery,
)
from apache_beam.options.pipeline_options import PipelineOptions


class ReadJdbcQueryDoFn(beam.DoFn):
    @staticmethod
    def _redact_ref(value: str) -> str:
        value = (value or "").strip()
        if not value:
            return ""
        if "/versions/" in value:
            return value.rsplit("/versions/", 1)[0] + "/versions/<redacted>"
        return value

    @classmethod
    def _resolve_secret_credentials(cls, secret_ref: str) -> tuple[str, str]:
        import json as _json
        import logging as _logging

        from google.cloud import secretmanager

        log = _logging.getLogger("batch.dataflow.pipeline")
        if not secret_ref:
            raise RuntimeError("secret_ref is required")

        log.info("Resolving DB credential secret secret_ref=%s", cls._redact_ref(secret_ref))
        client = secretmanager.SecretManagerServiceClient()
        response = client.access_secret_version(name=secret_ref)
        raw = response.payload.data.decode("utf-8").strip()
        try:
            payload = _json.loads(raw)
        except _json.JSONDecodeError:
            username, _, password = raw.partition(":")
            if password:
                return username.strip(), password.strip()
            return "", raw
        username = str(
            payload.get("username")
            or payload.get("user")
            or payload.get("db_user")
            or ""
        )
        password = str(
            payload.get("password")
            or payload.get("db_password")
            or payload.get("pwd")
            or payload.get("secret")
            or ""
        )
        return username, password

    @classmethod
    def _resolve_text_secret(cls, secret_ref: str) -> str:
        import logging as _logging

        from google.cloud import secretmanager

        log = _logging.getLogger("batch.dataflow.pipeline")
        if not secret_ref:
            raise RuntimeError("text secret_ref is required")

        log.info("Resolving text secret secret_ref=%s", cls._redact_ref(secret_ref))
        client = secretmanager.SecretManagerServiceClient()
        response = client.access_secret_version(name=secret_ref)
        return response.payload.data.decode("utf-8")

    @staticmethod
    def _normalize_value(value: Any) -> Any:
        import base64 as _base64
        import datetime as _dt
        import decimal as _decimal

        if value is None:
            return None
        if isinstance(value, _decimal.Decimal):
            return str(value)
        if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
            return value.isoformat()
        if isinstance(value, bytes):
            return _base64.b64encode(value).decode("ascii")
        if isinstance(value, bytearray):
            return _base64.b64encode(bytes(value)).decode("ascii")
        return value

    @staticmethod
    def _open_ssh_tunnel(
        *,
        jump_host: str,
        jump_port: int,
        jump_user: str,
        private_key_pem: str,
        remote_host: str,
        remote_port: int,
        connect_timeout_sec: int,
        keepalive_sec: int,
    ):
        import io
        import select
        import socketserver
        import threading

        import paramiko

        def load_pkey():
            for key_cls in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey):
                try:
                    return key_cls.from_private_key(io.StringIO(private_key_pem))
                except Exception:
                    continue
            raise RuntimeError("Unsupported or invalid SSH private key")

        class TunnelForwardServer(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

            def __init__(self, local_addr, handler, *, transport, remote_host, remote_port):
                self.transport = transport
                self.remote_host = remote_host
                self.remote_port = remote_port
                super().__init__(local_addr, handler)

        class TunnelHandler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                try:
                    channel = self.server.transport.open_channel(
                        "direct-tcpip",
                        (self.server.remote_host, self.server.remote_port),
                        self.request.getpeername(),
                    )
                except Exception:
                    return
                if channel is None:
                    return
                sockets = [self.request, channel]
                try:
                    while True:
                        rlist, _, _ = select.select(sockets, [], [], 1.0)
                        if self.request in rlist:
                            data = self.request.recv(8192)
                            if not data:
                                break
                            channel.sendall(data)
                        if channel in rlist:
                            data = channel.recv(8192)
                            if not data:
                                break
                            self.request.sendall(data)
                finally:
                    channel.close()
                    self.request.close()

        class Tunnel:
            local_host = "127.0.0.1"

            def __init__(self):
                self.local_port = 0
                self._client = None
                self._server = None

            def __enter__(self):
                client = paramiko.SSHClient()
                client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                client.connect(
                    hostname=jump_host,
                    port=int(jump_port),
                    username=jump_user,
                    pkey=load_pkey(),
                    timeout=int(connect_timeout_sec),
                    banner_timeout=int(connect_timeout_sec),
                    auth_timeout=int(connect_timeout_sec),
                )
                transport = client.get_transport()
                if transport is None:
                    client.close()
                    raise RuntimeError("SSH transport was not established")
                transport.set_keepalive(int(keepalive_sec))

                server = TunnelForwardServer(
                    (self.local_host, 0),
                    TunnelHandler,
                    transport=transport,
                    remote_host=remote_host,
                    remote_port=int(remote_port),
                )
                self.local_port = int(server.server_address[1])
                threading.Thread(target=server.serve_forever, daemon=True).start()
                self._client = client
                self._server = server
                return self

            def __exit__(self, exc_type, exc, tb) -> None:
                if self._server is not None:
                    self._server.shutdown()
                    self._server.server_close()
                if self._client is not None:
                    self._client.close()

        return Tunnel().__enter__()

    def _source_connect(self, username: str, password: str):
        import logging as _logging

        log = _logging.getLogger("batch.dataflow.pipeline")
        tunnel = None
        log.info(
            "Opening source connection db_type=%s connection_mode=%s jdbc_url_prefix=%s jump_host=%s jump_port=%s",
            self.db_type,
            self.connection_mode,
            self.jdbc_url.split("://", 1)[0] if "://" in self.jdbc_url else self.jdbc_url[:24],
            self.jump_host if self.connection_mode == "ssh_tunnel" else "",
            self.jump_port if self.connection_mode == "ssh_tunnel" else "",
        )

        if self.db_type == "mysql":
            import pymysql

            url = self.jdbc_url.replace("jdbc:mysql://", "", 1)
            host_part, db_part = url.split("/", 1)
            host, port = (host_part.split(":", 1) + ["3306"])[:2]
            db_name = db_part.split("?", 1)[0]
            if self.connection_mode == "ssh_tunnel":
                log.info(
                    "Starting SSH tunnel for MySQL jump_host=%s remote_host=%s remote_port=%s",
                    self.jump_host,
                    self.tunnel_target_host_override or host,
                    int(self.tunnel_target_port_override or int(port)),
                )
                tunnel = self._open_ssh_tunnel(
                    jump_host=self.jump_host,
                    jump_port=int(self.jump_port or 22),
                    jump_user=self.jump_user,
                    private_key_pem=self._resolve_text_secret(self.jump_private_key_secret_ref),
                    remote_host=self.tunnel_target_host_override or host,
                    remote_port=int(self.tunnel_target_port_override or int(port)),
                    connect_timeout_sec=int(self.tunnel_connect_timeout_sec or 15),
                    keepalive_sec=int(self.tunnel_keepalive_sec or 30),
                )
                host = tunnel.local_host
                port = str(tunnel.local_port)
            conn = pymysql.connect(
                host=host,
                port=int(port),
                db=db_name,
                user=username,
                password=password,
                charset="utf8mb4",
                cursorclass=pymysql.cursors.Cursor,
            )
            return conn, tunnel

        if self.db_type == "postgres":
            import psycopg2

            url = self.jdbc_url.replace("jdbc:postgresql://", "", 1)
            host_part, db_part = url.split("/", 1)
            host, port = (host_part.split(":", 1) + ["5432"])[:2]
            db_name = db_part.split("?", 1)[0]
            if self.connection_mode == "ssh_tunnel":
                log.info(
                    "Starting SSH tunnel for PostgreSQL jump_host=%s remote_host=%s remote_port=%s",
                    self.jump_host,
                    self.tunnel_target_host_override or host,
                    int(self.tunnel_target_port_override or int(port)),
                )
                tunnel = self._open_ssh_tunnel(
                    jump_host=self.jump_host,
                    jump_port=int(self.jump_port or 22),
                    jump_user=self.jump_user,
                    private_key_pem=self._resolve_text_secret(self.jump_private_key_secret_ref),
                    remote_host=self.tunnel_target_host_override or host,
                    remote_port=int(self.tunnel_target_port_override or int(port)),
                    connect_timeout_sec=int(self.tunnel_connect_timeout_sec or 15),
                    keepalive_sec=int(self.tunnel_keepalive_sec or 30),
                )
                host = tunnel.local_host
                port = str(tunnel.local_port)
            conn = psycopg2.connect(
                host=host,
                port=int(port),
                dbname=db_name,
                user=username,
                password=password,
            )
            return conn, tunnel

        if self.db_type == "mssql":
            import pymssql

            url = self.jdbc_url.replace("jdbc:sqlserver://", "", 1)
            host_part, rest = (url.split(";", 1) + [""])[:2]
            host, port = (host_part.split(":", 1) + ["1433"])[:2]
            params = dict(kv.split("=", 1) for kv in rest.split(";") if "=" in kv)
            db_name = params.get("databaseName", "master")
            if self.connection_mode == "ssh_tunnel":
                log.info(
                    "Starting SSH tunnel for MSSQL jump_host=%s remote_host=%s remote_port=%s",
                    self.jump_host,
                    self.tunnel_target_host_override or host,
                    int(self.tunnel_target_port_override or int(port)),
                )
                tunnel = self._open_ssh_tunnel(
                    jump_host=self.jump_host,
                    jump_port=int(self.jump_port or 22),
                    jump_user=self.jump_user,
                    private_key_pem=self._resolve_text_secret(self.jump_private_key_secret_ref),
                    remote_host=self.tunnel_target_host_override or host,
                    remote_port=int(self.tunnel_target_port_override or int(port)),
                    connect_timeout_sec=int(self.tunnel_connect_timeout_sec or 15),
                    keepalive_sec=int(self.tunnel_keepalive_sec or 30),
                )
                host = tunnel.local_host
                port = str(tunnel.local_port)
            conn = pymssql.connect(
                server=host,
                port=int(port),
                database=db_name,
                user=username,
                password=password,
            )
            return conn, tunnel

        raise ValueError(f"Unsupported db_type: {self.db_type!r}")

    def __init__(
        self,
        *,
        db_type: str,
        jdbc_url: str,
        username: str,
        secret_ref: str,
        query: str,
        fetch_size: int,
        connection_mode: str,
        jump_host: str,
        jump_port: int,
        jump_user: str,
        jump_private_key_secret_ref: str,
        tunnel_target_host_override: str,
        tunnel_target_port_override: int,
        tunnel_connect_timeout_sec: int,
        tunnel_keepalive_sec: int,
    ) -> None:
        self.db_type = db_type
        self.jdbc_url = jdbc_url
        self.username = username
        self.secret_ref = secret_ref
        self.query = query
        self.fetch_size = fetch_size
        self.connection_mode = connection_mode
        self.jump_host = jump_host
        self.jump_port = jump_port
        self.jump_user = jump_user
        self.jump_private_key_secret_ref = jump_private_key_secret_ref
        self.tunnel_target_host_override = tunnel_target_host_override
        self.tunnel_target_port_override = tunnel_target_port_override
        self.tunnel_connect_timeout_sec = tunnel_connect_timeout_sec
        self.tunnel_keepalive_sec = tunnel_keepalive_sec

    def process(self, unused_element: None):
        import logging as _logging

        log = _logging.getLogger("batch.dataflow.pipeline")
        log.info(
            "ReadJdbcQueryDoFn starting db_type=%s connection_mode=%s fetch_size=%s output query_length=%s",
            self.db_type,
            self.connection_mode,
            self.fetch_size,
            len(self.query or ""),
        )
        try:
            secret_username, password = self._resolve_secret_credentials(self.secret_ref)
            effective_username = self.username or secret_username
            if not effective_username:
                raise RuntimeError("Username is required in either batch_connection.username or secret payload")
            if not password:
                raise RuntimeError(
                    "Password is required in Secret Manager payload. Expected JSON key 'password' "
                    "or a plaintext password secret."
                )

            conn, tunnel = self._source_connect(username=effective_username, password=password)
        except Exception:
            log.exception(
                "Failed before source query execution db_type=%s connection_mode=%s jump_host=%s",
                self.db_type,
                self.connection_mode,
                self.jump_host if self.connection_mode == "ssh_tunnel" else "",
            )
            raise

        try:
            with conn.cursor() as cursor:
                log.info("Executing source query for db_type=%s", self.db_type)
                cursor.execute(self.query)
                column_names = [str(desc[0]) for desc in (cursor.description or [])]
                log.info("Source query started column_count=%s", len(column_names))
                row_count = 0
                while True:
                    rows = cursor.fetchmany(self.fetch_size)
                    if not rows:
                        break
                    row_count += len(rows)
                    for row in rows:
                        yield {
                            column_name: self._normalize_value(value)
                            for column_name, value in zip(column_names, row)
                        }
                log.info("Source query completed rows_read=%s", row_count)
        except Exception:
            log.exception("Source query failed db_type=%s connection_mode=%s", self.db_type, self.connection_mode)
            raise
        finally:
            conn.close()
            if tunnel is not None:
                tunnel.__exit__(None, None, None)


def run(argv: list[str] | None = None) -> None:
    log = logging.getLogger("batch.dataflow.pipeline")
    parser = argparse.ArgumentParser()
    parser.add_argument("--db_type", required=True)
    parser.add_argument("--jdbc_url", required=True)
    parser.add_argument("--username", default="")
    parser.add_argument("--secret_ref", required=True)
    parser.add_argument("--query", required=True)
    parser.add_argument("--output_table", required=True)
    parser.add_argument("--bigquery_temp_dir", default="")
    parser.add_argument("--fetch_size", type=int, default=1000)
    parser.add_argument("--connection_mode", default="direct")
    parser.add_argument("--jump_host", default="")
    parser.add_argument("--jump_port", type=int, default=22)
    parser.add_argument("--jump_user", default="")
    parser.add_argument("--jump_private_key_secret_ref", default="")
    parser.add_argument("--tunnel_target_host_override", default="")
    parser.add_argument("--tunnel_target_port_override", type=int, default=0)
    parser.add_argument("--tunnel_connect_timeout_sec", type=int, default=15)
    parser.add_argument("--tunnel_keepalive_sec", type=int, default=30)
    known_args, pipeline_args = parser.parse_known_args(argv)

    log.info(
        "Batch Dataflow template starting db_type=%s connection_mode=%s output_table=%s "
        "bigquery_temp_dir=%s jump_host=%s pipeline_args=%s",
        known_args.db_type,
        known_args.connection_mode,
        known_args.output_table,
        known_args.bigquery_temp_dir,
        known_args.jump_host if known_args.connection_mode == "ssh_tunnel" else "",
        pipeline_args,
    )
    options = PipelineOptions(pipeline_args)

    try:
        with beam.Pipeline(options=options) as pipeline:
            rows = (
                pipeline
                | "CreateTrigger" >> beam.Create([None])
                | "ReadJdbcRows" >> beam.ParDo(
                    ReadJdbcQueryDoFn(
                        db_type=known_args.db_type,
                        jdbc_url=known_args.jdbc_url,
                        username=known_args.username,
                        secret_ref=known_args.secret_ref,
                        query=known_args.query,
                        fetch_size=max(1, int(known_args.fetch_size)),
                        connection_mode=known_args.connection_mode,
                        jump_host=known_args.jump_host,
                        jump_port=int(known_args.jump_port or 22),
                        jump_user=known_args.jump_user,
                        jump_private_key_secret_ref=known_args.jump_private_key_secret_ref,
                        tunnel_target_host_override=known_args.tunnel_target_host_override,
                        tunnel_target_port_override=int(known_args.tunnel_target_port_override or 0),
                        tunnel_connect_timeout_sec=int(known_args.tunnel_connect_timeout_sec or 15),
                        tunnel_keepalive_sec=int(known_args.tunnel_keepalive_sec or 30),
                    )
                )
            )

            rows | "WriteToBigQuery" >> WriteToBigQuery(
                table=known_args.output_table,
                schema=SCHEMA_AUTODETECT,
                method="FILE_LOADS",
                custom_gcs_temp_location=(known_args.bigquery_temp_dir or None),
                write_disposition=BigQueryDisposition.WRITE_TRUNCATE,
                create_disposition=BigQueryDisposition.CREATE_NEVER,
            )
        log.info("Batch Dataflow template completed output_table=%s", known_args.output_table)
    except Exception:
        log.exception("Batch Dataflow template failed output_table=%s", known_args.output_table)
        raise


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
