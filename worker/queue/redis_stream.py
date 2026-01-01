from __future__ import annotations

import socket
from typing import Any

try:
    from worker.config import Config
    from worker.models import StreamMessage
except ModuleNotFoundError:
    from config import Config
    from models import StreamMessage


class RedisClient:
    def __init__(self, addr: str, timeout: float = 10.0) -> None:
        host, port = addr.split(":", 1)
        self.host = host
        self.port = int(port)
        self.timeout = timeout

    def command(self, *args: str) -> Any:
        try:
            with socket.create_connection((self.host, self.port), timeout=self.timeout) as sock:
                sock.settimeout(self.timeout)
                sock.sendall(self._encode(args))
                reader = sock.makefile("rb")
                return self._read(reader)
        except OSError as exc:
            raise RedisConnectionError(f"redis_unavailable: {self.host}:{self.port}: {exc}") from exc

    def _encode(self, args: tuple[str, ...]) -> bytes:
        chunks = [f"*{len(args)}\r\n".encode()]
        for arg in args:
            encoded = arg.encode("utf-8")
            chunks.append(f"${len(encoded)}\r\n".encode())
            chunks.append(encoded + b"\r\n")
        return b"".join(chunks)

    def _read(self, reader: Any) -> Any:
        prefix = reader.read(1)
        if not prefix:
            raise RedisConnectionError("redis connection closed while reading response")

        if prefix == b"+":
            return reader.readline().rstrip(b"\r\n").decode()
        if prefix == b"-":
            message = reader.readline().rstrip(b"\r\n").decode()
            raise RuntimeError(message)
        if prefix == b":":
            return int(reader.readline().rstrip(b"\r\n"))
        if prefix == b"$":
            size = int(reader.readline().rstrip(b"\r\n"))
            if size == -1:
                return None
            data = reader.read(size)
            reader.read(2)
            return data.decode()
        if prefix == b"*":
            size = int(reader.readline().rstrip(b"\r\n"))
            if size == -1:
                return None
            return [self._read(reader) for _ in range(size)]

        raise RuntimeError(f"unexpected redis response prefix: {prefix!r}")


class RedisConnectionError(RuntimeError):
    pass


def ensure_group(redis: RedisClient, cfg: Config) -> None:
    try:
        redis.command("XGROUP", "CREATE", cfg.stream_key, cfg.group_name, "0", "MKSTREAM")
    except RuntimeError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def hset(redis: RedisClient, key: str, fields: dict[str, str]) -> None:
    args = ["HSET", key]
    for field, value in fields.items():
        args.extend([field, value])
    redis.command(*args)


def hgetall(redis: RedisClient, key: str) -> dict[str, str]:
    values = redis.command("HGETALL", key)
    if not values:
        return {}
    return {values[index]: values[index + 1] for index in range(0, len(values), 2)}


def expire(redis: RedisClient, key: str, ttl_seconds: int) -> None:
    redis.command("EXPIRE", key, str(ttl_seconds))


def smembers(redis: RedisClient, key: str) -> list[str]:
    values = redis.command("SMEMBERS", key)
    if not values:
        return []
    return [str(value) for value in values]


def sadd(redis: RedisClient, key: str, *values: str) -> None:
    if values:
        redis.command("SADD", key, *values)


def srem(redis: RedisClient, key: str, *values: str) -> None:
    if values:
        redis.command("SREM", key, *values)


def xadd(redis: RedisClient, key: str, fields: dict[str, str]) -> str:
    args = ["XADD", key, "*"]
    for field, value in fields.items():
        args.extend([field, value])
    return str(redis.command(*args))


def xack(redis: RedisClient, cfg: Config, message_id: str) -> None:
    redis.command("XACK", cfg.stream_key, cfg.group_name, message_id)


def job_lease_key(job_id: str) -> str:
    return f"job:{job_id}:lease"


def acquire_job_lease(redis: RedisClient, cfg: Config, job_id: str, token: str) -> bool:
    result = redis.command("SET", job_lease_key(job_id), token, "NX", "PX", str(cfg.job_lease_ttl_ms))
    return result == "OK"


def release_job_lease(redis: RedisClient, job_id: str, token: str) -> bool:
    script = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
    result = redis.command("EVAL", script, "1", job_lease_key(job_id), token)
    return int(result or 0) == 1


def parse_stream_entries(raw_messages: Any, source: str) -> list[StreamMessage]:
    if not raw_messages:
        return []

    messages: list[StreamMessage] = []
    for raw_message in raw_messages:
        if not isinstance(raw_message, list) or len(raw_message) != 2:
            continue
        message_id = str(raw_message[0])
        raw_fields = raw_message[1]
        if not isinstance(raw_fields, list):
            continue
        fields = {str(raw_fields[index]): str(raw_fields[index + 1]) for index in range(0, len(raw_fields), 2)}
        messages.append(StreamMessage(message_id=message_id, fields=fields, source=source))
    return messages


def read_one(redis: RedisClient, cfg: Config) -> StreamMessage | None:
    response = redis.command(
        "XREADGROUP",
        "GROUP",
        cfg.group_name,
        cfg.consumer_name,
        "COUNT",
        "1",
        "BLOCK",
        str(cfg.block_ms),
        "STREAMS",
        cfg.stream_key,
        ">",
    )
    if not response:
        return None

    stream_messages = response[0][1]
    messages = parse_stream_entries(stream_messages, "new")
    return messages[0] if messages else None


def reclaim_pending(redis: RedisClient, cfg: Config) -> list[StreamMessage]:
    response = redis.command(
        "XAUTOCLAIM",
        cfg.stream_key,
        cfg.group_name,
        cfg.consumer_name,
        str(cfg.reclaim_min_idle_ms),
        "0-0",
        "COUNT",
        str(cfg.reclaim_batch_size),
    )
    if not response or not isinstance(response, list) or len(response) < 2:
        return []

    raw_messages = response[1]
    return parse_stream_entries(raw_messages, "reclaimed")
