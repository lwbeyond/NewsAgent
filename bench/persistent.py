"""One TCP connection per process. Bench-only. Production RedisClient is unchanged."""

from __future__ import annotations

import socket

from worker.queue.redis_stream import RedisClient, RedisConnectionError


class PersistentRedisClient(RedisClient):
    """Same RESP commands as RedisClient, but the socket stays open.

    TCP_NODELAY is set so Nagle does not add a delay between small writes.
    A broken socket is closed and the error is raised. The command is not
    retried, because a retry could repeat an XADD that the server already
    applied.
    """

    def __init__(self, addr: str, timeout: float = 30.0) -> None:
        super().__init__(addr, timeout=timeout)
        self._sock: socket.socket | None = None
        self._reader = None
        self.retry_count = 0
        self.bench_client = "persistent"

    def close(self) -> None:
        reader = self._reader
        sock = self._sock
        self._reader = None
        self._sock = None
        if reader is not None:
            try:
                reader.close()
            except OSError:
                pass
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def _ensure(self) -> None:
        if self._sock is not None:
            return
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(self.timeout)
        self._sock = sock
        self._reader = sock.makefile("rb")

    def command(self, *args: str):
        self._ensure()
        assert self._sock is not None and self._reader is not None
        try:
            self._sock.sendall(self._encode(args))
            return self._read(self._reader)
        except OSError as exc:
            self.close()
            raise RedisConnectionError(f"redis_unavailable: {self.host}:{self.port}: {exc}") from exc
