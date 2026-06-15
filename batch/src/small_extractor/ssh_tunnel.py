from __future__ import annotations

import io
import select
import socketserver
import threading

import paramiko


class _TunnelForwardServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, local_addr, handler, *, transport, remote_host, remote_port):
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


def _load_pkey(private_key_pem: str):
    for key_cls in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey):
        try:
            return key_cls.from_private_key(io.StringIO(private_key_pem))
        except Exception:
            continue
    raise RuntimeError("Unsupported or invalid SSH private key")


class SshTunnel:
    def __init__(
        self,
        *,
        jump_host: str,
        jump_port: int,
        jump_user: str,
        private_key_pem: str,
        remote_host: str,
        remote_port: int,
        connect_timeout_sec: int = 15,
        keepalive_sec: int = 30,
    ) -> None:
        self.jump_host = jump_host
        self.jump_port = jump_port
        self.jump_user = jump_user
        self.private_key_pem = private_key_pem
        self.remote_host = remote_host
        self.remote_port = remote_port
        self.connect_timeout_sec = connect_timeout_sec
        self.keepalive_sec = keepalive_sec
        self.local_host = "127.0.0.1"
        self.local_port = 0
        self._client = None
        self._server = None
        self._thread = None

    def __enter__(self) -> "SshTunnel":
        pkey = _load_pkey(self.private_key_pem)
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        client.connect(
            hostname=self.jump_host,
            port=int(self.jump_port),
            username=self.jump_user,
            pkey=pkey,
            timeout=self.connect_timeout_sec,
            banner_timeout=self.connect_timeout_sec,
            auth_timeout=self.connect_timeout_sec,
        )
        transport = client.get_transport()
        if transport is None:
            client.close()
            raise RuntimeError("SSH transport was not established")
        transport.set_keepalive(int(self.keepalive_sec))

        server = _TunnelForwardServer(
            (self.local_host, 0),
            _TunnelHandler,
            transport=transport,
            remote_host=self.remote_host,
            remote_port=int(self.remote_port),
        )
        self.local_port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self._client = client
        self._server = server
        self._thread = thread
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
        if self._client is not None:
            self._client.close()
