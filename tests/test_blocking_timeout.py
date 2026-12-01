"""Blocking commands whose server timeout exceeds socket_timeout (#2807)."""

import threading
import time

import pytest

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from redis.utils import SENTINEL, _blocking_read_timeout

from .conftest import _get_client

SOCKET_TIMEOUT = 0.5
KEY = "blocking-timeout"


@pytest.mark.parametrize(
    "socket_timeout, server_timeout, expected",
    [
        (1, 3, 4),
        (1, 2.5, 3.5),
        (1, "3", 4),
        (5, 0.1, 5.1),
        (1, 0, None),
        (None, 3, SENTINEL),
        (1, None, SENTINEL),
        (1, SENTINEL, SENTINEL),
        (1, b"bad", SENTINEL),
    ],
)
def test_blocking_read_timeout(socket_timeout, server_timeout, expected):
    result = _blocking_read_timeout(socket_timeout, server_timeout)
    if expected is SENTINEL or expected is None:
        assert result is expected
    else:
        assert result == expected


@pytest.mark.onlynoncluster
@pytest.mark.fixed_client
@pytest.mark.parametrize("protocol", [2, 3])
class TestBlockingTimeoutLongerThanSocketTimeout:
    def _client(self, request, protocol, **kwargs):
        kwargs.setdefault("socket_timeout", SOCKET_TIMEOUT)
        return _get_client(
            redis.Redis, request, protocol=protocol, decode_responses=True, **kwargs
        )

    def test_brpop_waits_for_server_timeout(self, request, protocol):
        r = self._client(request, protocol, single_connection_client=False)
        start = time.monotonic()
        assert r.brpop(KEY, timeout=1) is None
        assert time.monotonic() - start >= 1
        assert r.echo("AAA") == "AAA"

    def test_blocking_commands_wait_for_server_timeout(self, request, protocol):
        r = self._client(request, protocol, single_connection_client=False)
        assert r.blpop(KEY, timeout=1) is None
        assert r.brpoplpush(KEY, "dst", timeout=1) is None
        assert r.blmove(KEY, "dst", timeout=1) is None
        assert r.blmpop(1, 1, KEY, direction="LEFT") is None
        assert r.echo("AAA") == "AAA"

    def test_brpop_zero_timeout_waits_past_socket_timeout(self, request, protocol):
        r = self._client(request, protocol, single_connection_client=False)
        pusher = self._client(request, protocol, flushdb=False)
        timer = threading.Timer(2 * SOCKET_TIMEOUT, pusher.rpush, (KEY, "v"))
        timer.start()
        try:
            assert tuple(r.brpop(KEY, timeout=0)) == (KEY, "v")
        finally:
            timer.join()
        assert r.echo("AAA") == "AAA"

    def test_late_reply_closes_connection(self, request, protocol):
        # A single connection so the next command reads from the same socket.
        r = self._client(request, protocol, retry=Retry(NoBackoff(), 0))
        sleeper = self._client(request, protocol, flushdb=False, socket_timeout=10)
        # Freeze the server past the client deadline (1 s + SOCKET_TIMEOUT),
        # so BRPOP's nil reply arrives after the client has given up.
        timer = threading.Timer(0.2, sleeper.execute_command, ("DEBUG", "SLEEP", 2))
        timer.start()
        try:
            with pytest.raises(redis.TimeoutError):
                r.brpop(KEY, timeout=1)
        finally:
            timer.join()
        assert r.echo("AAA") == "AAA"
