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

    def command(self, *args: str, timeout: float | None = None) -> Any:
        effective = self.timeout if timeout is None else timeout
        try:
            sock = socket.create_connection((self.host, self.port), timeout=effective)
        except OSError as exc:
            raise RedisConnectionError(f"redis_unavailable: {self.host}:{self.port}: {exc}") from exc
        try:
            sock.settimeout(effective)
            try:
                sock.sendall(self._encode(args))
                reader = sock.makefile("rb")
                return self._read(reader)
            except TimeoutError as exc:
                raise RedisTimeoutError(f"redis_unavailable: {self.host}:{self.port}: {exc}") from exc
            except OSError as exc:
                raise RedisConnectionError(f"redis_unavailable: {self.host}:{self.port}: {exc}") from exc
        finally:
            sock.close()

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
            return reader.readline().rstrip(b"\r\n").decode("utf-8", errors="replace")
        if prefix == b"-":
            message = reader.readline().rstrip(b"\r\n").decode("utf-8", errors="replace")
            raise RuntimeError(message)
        if prefix == b":":
            return int(reader.readline().rstrip(b"\r\n"))
        if prefix == b"$":
            size = int(reader.readline().rstrip(b"\r\n"))
            if size == -1:
                return None
            data = reader.read(size)
            reader.read(2)
            return data.decode("utf-8", errors="replace")
        if prefix == b"*":
            size = int(reader.readline().rstrip(b"\r\n"))
            if size == -1:
                return None
            return [self._read(reader) for _ in range(size)]

        raise RuntimeError(f"unexpected redis response prefix: {prefix!r}")


class RedisConnectionError(RuntimeError):
    pass


class RedisTimeoutError(RedisConnectionError):
    """Socket read timed out. A blocking XREADGROUP treats this as an empty read."""


def ensure_group(redis: RedisClient, cfg: Config) -> None:
    try:
        redis.command("XGROUP", "CREATE", cfg.stream_key, cfg.group_name, "0", "MKSTREAM")
    except RuntimeError as exc:
        if not str(exc).startswith("BUSYGROUP"):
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


def xack(redis: RedisClient, cfg: Config, message_id: str) -> int:
    result = redis.command("XACK", cfg.stream_key, cfg.group_name, message_id)
    try:
        return int(result or 0)
    except (TypeError, ValueError):
        return 0


def job_lease_key(job_id: str) -> str:
    # lease:job: cannot alias the job hash job:{id} or the event stream job:{id}:events.
    return f"lease:job:{job_id}"


def acquire_job_lease(redis: RedisClient, cfg: Config, job_id: str, token: str) -> bool:
    result = redis.command("SET", job_lease_key(job_id), token, "NX", "PX", str(cfg.job_lease_ttl_ms))
    return result == "OK"


def release_job_lease(redis: RedisClient, job_id: str, token: str) -> bool:
    script = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
    result = redis.command("EVAL", script, "1", job_lease_key(job_id), token)
    return int(result or 0) == 1


def _field_value(value: Any) -> str:
    if value is None:
        return ""
    return str(value)


def renew_job_lease(redis: RedisClient, cfg: Config, job_id: str, token: str) -> bool:
    """Refresh PX only while the key still holds this token. A stale token is a no-op."""
    script = (
        "if redis.call('GET', KEYS[1]) == ARGV[1] then "
        "return redis.call('PEXPIRE', KEYS[1], ARGV[2]) else return 0 end"
    )
    result = redis.command(
        "EVAL",
        script,
        "1",
        job_lease_key(job_id),
        token,
        str(cfg.job_lease_ttl_ms),
    )
    return int(result or 0) == 1


def parse_stream_entries(raw_messages: Any, source: str) -> list[StreamMessage]:
    if not raw_messages:
        return []
    try:
        raw_iter = iter(raw_messages)
    except TypeError:
        return []

    messages: list[StreamMessage] = []
    for raw_message in raw_iter:
        if not isinstance(raw_message, list) or len(raw_message) != 2:
            continue
        message_id = "" if raw_message[0] is None else str(raw_message[0])
        raw_fields = raw_message[1]
        if not isinstance(raw_fields, list) or len(raw_fields) % 2 != 0:
            continue
        fields: dict[str, str] = {}
        for index in range(0, len(raw_fields), 2):
            key = raw_fields[index]
            if key is None:
                continue
            fields[str(key)] = _field_value(raw_fields[index + 1])
        messages.append(StreamMessage(message_id=message_id, fields=fields, source=source))
    return messages


def _command(redis: RedisClient, args: tuple[str, ...], timeout: float) -> Any:
    try:
        return redis.command(*args, timeout=timeout)
    except TypeError as exc:
        # Fakes used by older tests accept *args only.
        if "timeout" not in str(exc):
            raise
        return redis.command(*args)


def read_one(redis: RedisClient, cfg: Config) -> StreamMessage | None:
    client_timeout = float(getattr(redis, "timeout", 0.0) or 0.0)
    # BLOCK is in milliseconds. Keep the socket open until Redis answers,
    # plus a margin, even when the client default timeout is shorter.
    block_timeout = max(client_timeout, cfg.block_ms / 1000 + 2)
    try:
        response = _command(
            redis,
            (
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
            ),
            block_timeout,
        )
    except RedisTimeoutError:
        return None
    if not response:
        return None

    try:
        stream_messages = response[0][1]
    except (TypeError, IndexError, KeyError):
        return None
    if isinstance(stream_messages, list):
        for raw_message in stream_messages:
            if (
                isinstance(raw_message, list)
                and len(raw_message) == 2
                and raw_message[1] is None
                and raw_message[0] is not None
            ):
                xack(redis, cfg, str(raw_message[0]))
    messages = parse_stream_entries(stream_messages, "new")
    return messages[0] if messages else None


def _reclaim_cursors(redis: Any) -> dict[tuple[str, str, str], str]:
    cursors = getattr(redis, "_reclaim_cursors", None)
    if not isinstance(cursors, dict):
        cursors = {}
        try:
            setattr(redis, "_reclaim_cursors", cursors)
        except Exception:
            return cursors
    return cursors


def _cleanup_deleted_ids(redis: RedisClient, cfg: Config, deleted_ids: list[str]) -> None:
    if not deleted_ids:
        return
    redis.command("XACK", cfg.stream_key, cfg.group_name, *deleted_ids)
    redis.command("XDEL", cfg.stream_key, *deleted_ids)


def reclaim_pending_page(
    redis: RedisClient,
    cfg: Config,
    start_id: str = "0-0",
) -> tuple[list[StreamMessage], str, list[str]]:
    response = redis.command(
        "XAUTOCLAIM",
        cfg.stream_key,
        cfg.group_name,
        cfg.consumer_name,
        str(cfg.reclaim_min_idle_ms),
        start_id,
        "COUNT",
        str(cfg.reclaim_batch_size),
    )
    if not isinstance(response, list) or len(response) < 2:
        return [], "0-0", []

    raw_cursor = response[0]
    next_cursor = "0-0" if raw_cursor is None or raw_cursor == "" else str(raw_cursor)
    deleted_ids: list[str] = []
    if len(response) >= 3 and isinstance(response[2], list):
        deleted_ids = [str(item) for item in response[2] if item is not None]
    return parse_stream_entries(response[1], "reclaimed"), next_cursor, deleted_ids


def reclaim_pending(redis: RedisClient, cfg: Config, start_id: str = "0-0") -> list[StreamMessage]:
    cursors = _reclaim_cursors(redis)
    key = (cfg.stream_key, cfg.group_name, cfg.consumer_name)
    cursor = start_id if start_id != "0-0" else cursors.get(key, "0-0")
    batch = cfg.reclaim_batch_size
    collected: list[StreamMessage] = []
    seen_cursors: set[str] = set()
    # Empty pages (deleted ids, or a COUNT*10 scan hole) advance the cursor.
    # Stop at a live page, at cursor 0-0, or if the cursor does not move, so
    # min-idle 0 cannot spin on the same head inside one call.
    for _ in range(10000):
        if cursor in seen_cursors:
            break
        seen_cursors.add(cursor)
        messages, next_cursor, deleted_ids = reclaim_pending_page(redis, cfg, cursor)
        _cleanup_deleted_ids(redis, cfg, deleted_ids)
        if messages or batch <= 0:
            collected.extend(messages)
            cursors[key] = next_cursor
            break
        if next_cursor == "0-0" or next_cursor == cursor:
            cursors[key] = "0-0"
            break
        cursor = next_cursor
    else:
        cursors[key] = cursor
    if batch > 0:
        return collected[:batch]
    return collected
