"""Blocking commands whose server timeout exceeds socket_timeout (#2807)."""

import asyncio
import time

import pytest

import redis.asyncio as redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

SOCKET_TIMEOUT = 0.5
KEY = "blocking-timeout"


@pytest.mark.onlynoncluster
@pytest.mark.fixed_client
@pytest.mark.parametrize("protocol", [2, 3])
class TestBlockingTimeoutLongerThanSocketTimeout:
    async def _client(self, create_redis, protocol, **kwargs):
        kwargs.setdefault("socket_timeout", SOCKET_TIMEOUT)
        return await create_redis(protocol=protocol, decode_responses=True, **kwargs)

    async def test_brpop_waits_for_server_timeout(self, create_redis, protocol):
        r = await self._client(create_redis, protocol)
        start = time.monotonic()
        assert await r.brpop(KEY, timeout=1) is None
        assert time.monotonic() - start >= 1
        assert await r.echo("AAA") == "AAA"

    async def test_blocking_commands_wait_for_server_timeout(
        self, create_redis, protocol
    ):
        r = await self._client(create_redis, protocol)
        assert await r.blpop(KEY, timeout=1) is None
        assert await r.brpoplpush(KEY, "dst", timeout=1) is None
        assert await r.blmove(KEY, "dst", timeout=1) is None
        assert await r.blmpop(1, 1, KEY, direction="LEFT") is None
        assert await r.echo("AAA") == "AAA"

    async def test_brpop_zero_timeout_waits_past_socket_timeout(
        self, create_redis, protocol
    ):
        r = await self._client(create_redis, protocol)
        pusher = await self._client(create_redis, protocol, flushdb=False)

        async def push_later():
            await asyncio.sleep(2 * SOCKET_TIMEOUT)
            await pusher.rpush(KEY, "v")

        task = asyncio.create_task(push_later())
        try:
            assert tuple(await r.brpop(KEY, timeout=0)) == (KEY, "v")
        finally:
            await task
        assert await r.echo("AAA") == "AAA"

    async def test_late_reply_closes_connection(self, create_redis, protocol):
        # A single connection so the next command reads from the same socket.
        r = await self._client(
            create_redis,
            protocol,
            single_connection_client=True,
            retry=Retry(NoBackoff(), 0),
        )
        sleeper = await self._client(
            create_redis, protocol, flushdb=False, socket_timeout=10
        )

        # Freeze the server past the client deadline (1 s + SOCKET_TIMEOUT),
        # so BRPOP's nil reply arrives after the client has given up.
        async def freeze_server():
            await asyncio.sleep(0.2)
            await sleeper.execute_command("DEBUG", "SLEEP", 2)

        task = asyncio.create_task(freeze_server())
        try:
            with pytest.raises(redis.TimeoutError):
                await r.brpop(KEY, timeout=1)
        finally:
            await task
        assert await r.echo("AAA") == "AAA"
