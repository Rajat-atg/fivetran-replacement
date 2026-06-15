from __future__ import annotations

import io
import select
import socket
import socketserver
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator
from urllib.parse import urlparse

import psycopg2
import pymysql

try:
    import paramiko
except ModuleNotFoundError:  # Optional dependency; only required for ssh_tunnel mode.
    paramiko = None


@dataclass
class JumpHostConfig:
    host: str
    port: int
    username: str
    private_key_pem: str
    target_host_override: str | None = None
    target_port_override: int | None = None
    connect_timeout_sec: int = 15
    keepalive_sec: int = 30


def parse_jdbc_url(jdbc_url: str) -> dict[str, Any]:
    jdbc_url = jdbc_url.strip()
    if not jdbc_url.lower().startswith("jdbc:"):
        raise ValueError("Not a valid JDBC URL — must start with 'jdbc:'")
    rest = jdbc_url[5:]
    if rest.lower().startswith("sqlserver://"):
        host_and_rest = rest[len("sqlserver://"):]
        host_part, _, params = host_and_rest.partition(";")
        host, _, port = host_part.partition(":")
        db_name = ""
        for kv in params.split(";"):
            if kv.startswith("databaseName="):
                db_name = kv.split("=", 1)[1]
                break
        return {"host": host, "port": int(port or "1433"), "database": db_name}
    parsed = urlparse(rest)
    host = parsed.hostname or ""
    port = parsed.port or (5432 if "postgresql" in rest.lower() else 3306)
    database = parsed.path.lstrip("/") if parsed.path else ""
    if not host:
        raise ValueError("Could not extract host from JDBC URL")
    return {"host": host, "port": port, "database": database}


class _TunnelForwardServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, local_addr: tuple[str, int], handler, *, transport, remote_host, remote_port):
        self.transport = transport
        self.remote_host = remote_host
        self.remote_port = remote_port
        super().__init__(local_addr, handler)


class _TunnelHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        try:
            channel = self.server.transport.open_channel(  # type: ignore[attr-defined]
                "direct-tcpip",
                (self.server.remote_host, self.server.remote_port),  # type: ignore[attr-defined]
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
                    data = self.request.recv(1024 * 8)
                    if not data:
                        break
                    channel.sendall(data)
                if channel in rlist:
                    data = channel.recv(1024 * 8)
                    if not data:
                        break
                    self.request.sendall(data)
        finally:
            channel.close()
            self.request.close()


class SshTunnel:
    def __init__(self, cfg: JumpHostConfig, *, remote_host: str, remote_port: int):
        self.cfg = cfg
        self.remote_host = cfg.target_host_override or remote_host
        self.remote_port = int(cfg.target_port_override or remote_port)
        self.client: paramiko.SSHClient | None = None
        self.server: _TunnelForwardServer | None = None
        self.thread: threading.Thread | None = None
        self.local_host = "127.0.0.1"
        self.local_port = 0

    def __enter__(self) -> "SshTunnel":
        if paramiko is None:
            raise RuntimeError("paramiko is required for ssh_tunnel database connectivity")
        pkey = None
        for key_cls in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey):
            try:
                pkey = key_cls.from_private_key(io.StringIO(self.cfg.private_key_pem))
                break
            except Exception:
                continue
        if pkey is None:
            raise RuntimeError("Unsupported or invalid SSH private key")
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        client.connect(
            hostname=self.cfg.host,
            port=int(self.cfg.port),
            username=self.cfg.username,
            pkey=pkey,
            timeout=self.cfg.connect_timeout_sec,
            banner_timeout=self.cfg.connect_timeout_sec,
            auth_timeout=self.cfg.connect_timeout_sec,
        )
        transport = client.get_transport()
        if transport is None:
            client.close()
            raise RuntimeError("SSH transport was not established")
        transport.set_keepalive(int(self.cfg.keepalive_sec))

        server = _TunnelForwardServer((self.local_host, 0), _TunnelHandler, transport=transport, remote_host=self.remote_host, remote_port=self.remote_port)
        self.local_port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.client = client
        self.server = server
        self.thread = thread
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
        if self.client is not None:
            self.client.close()


@contextmanager
def open_db_connection(
    *,
    db_type: str,
    jdbc_url: str,
    username: str,
    password: str,
    db_name: str | None = None,
    connection_mode: str = "direct",
    jump_host_cfg: JumpHostConfig | None = None,
) -> Iterator[Any]:
    parsed = parse_jdbc_url(jdbc_url)
    host = parsed["host"]
    port = int(parsed["port"])
    database = db_name or parsed["database"]
    tunnel: SshTunnel | None = None
    effective_host = host
    effective_port = port

    try:
        if connection_mode == "ssh_tunnel":
            if jump_host_cfg is None:
                raise ValueError("jump_host_cfg is required for ssh_tunnel mode")
            tunnel = SshTunnel(jump_host_cfg, remote_host=host, remote_port=port)
            tunnel.__enter__()
            effective_host = tunnel.local_host
            effective_port = tunnel.local_port

        if db_type == "postgres":
            conn = psycopg2.connect(
                host=effective_host,
                port=effective_port,
                dbname=database or "postgres",
                user=username,
                password=password,
                connect_timeout=10,
            )
        elif db_type == "mysql":
            conn = pymysql.connect(
                host=effective_host,
                port=effective_port,
                user=username,
                password=password,
                database=database or "",
                connect_timeout=10,
            )
        else:
            raise ValueError(f"Unsupported db_type '{db_type}'")
        try:
            yield conn
        finally:
            conn.close()
    finally:
        if tunnel is not None:
            tunnel.__exit__(None, None, None)
