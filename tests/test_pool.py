"""Tests for pypool."""

import threading
import time

import pytest
from pypool import ConnectionPool, PoolExhaustedError, PoolConfig


class MockConnection:
    """A fake connection for testing."""

    _counter = 0
    _lock = threading.Lock()

    def __init__(self):
        with MockConnection._lock:
            MockConnection._counter += 1
            self.id = MockConnection._counter
        self.closed = False

    def close(self):
        self.closed = True

    def __repr__(self):
        return f"MockConnection({self.id})"


@pytest.fixture(autouse=True)
def reset_counter():
    MockConnection._counter = 0
    yield


class TestPoolConfig:
    def test_defaults(self):
        cfg = PoolConfig()
        assert cfg.pool_size == 5
        assert cfg.max_overflow == 10
        assert cfg.timeout == 30.0

    def test_invalid_pool_size(self):
        with pytest.raises(ValueError):
            PoolConfig(pool_size=0)

    def test_invalid_overflow(self):
        with pytest.raises(ValueError):
            PoolConfig(max_overflow=-2)

    def test_unlimited_overflow(self):
        cfg = PoolConfig(max_overflow=-1)
        assert cfg.max_overflow == -1

    def test_none_timeout(self):
        cfg = PoolConfig(timeout=None)
        assert cfg.timeout is None

    def test_invalid_timeout(self):
        with pytest.raises(ValueError):
            PoolConfig(timeout=-1)


class TestBasicPool:
    def test_pre_fills_connections(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=3, max_overflow=0))
        assert pool.size == 3

    def test_acquire_and_release(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=2, max_overflow=0))
        conn = pool.acquire()
        assert isinstance(conn, MockConnection)
        assert pool.size == 1
        pool.release(conn)
        assert pool.size == 2

    def test_context_manager(self):
        with ConnectionPool(MockConnection, PoolConfig(pool_size=2, max_overflow=0)) as pool:
            conn = pool.acquire()
            assert conn is not None
        # Pool closed after exiting context

    def test_closed_pool_raises(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=0))
        pool.close_all()
        with pytest.raises(RuntimeError, match="Pool is closed"):
            pool.acquire()


class TestOverflow:
    def test_overflow_creates_extra(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=2))
        c1 = pool.acquire()  # from pool
        c2 = pool.acquire()  # overflow
        assert pool.overflow_count == 1
        pool.release(c2)  # overflow returned -> closed
        pool.release(c1)  # back to pool

    def test_unlimited_overflow(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=-1))
        conns = [pool.acquire() for _ in range(10)]
        assert len(conns) == 10
        for c in conns:
            pool.release(c)

    def test_overflow_connection_closed_on_release(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=1))
        c1 = pool.acquire()
        c2 = pool.acquire()  # overflow
        pool.release(c1)  # back to pool
        pool.release(c2)  # overflow - gets closed
        assert c2.closed


class TestTimeout:
    def test_timeout_zero_fails_immediately(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=0, timeout=0))
        c1 = pool.acquire()
        with pytest.raises(PoolExhaustedError) as exc_info:
            pool.acquire()
        assert exc_info.value.pool_size == 1
        assert exc_info.value.max_overflow == 0
        pool.release(c1)

    def test_timeout_with_wait(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=0, timeout=0.1))
        c1 = pool.acquire()
        start = time.monotonic()
        with pytest.raises(PoolExhaustedError) as exc_info:
            pool.acquire()
        elapsed = time.monotonic() - start
        assert elapsed >= 0.08  # allow small tolerance
        assert exc_info.value.wait_time >= 0.08
        pool.release(c1)

    def test_per_request_timeout_override(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=0, timeout=10))
        c1 = pool.acquire()
        with pytest.raises(PoolExhaustedError):
            pool.acquire(timeout=0.05)
        pool.release(c1)

    def test_connection_becomes_available(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=0, timeout=2))
        c1 = pool.acquire()

        def release_later():
            time.sleep(0.1)
            pool.release(c1)

        t = threading.Thread(target=release_later)
        t.start()
        c2 = pool.acquire()  # should succeed
        assert c2 is not None
        t.join()
        pool.release(c2)


class TestStats:
    def test_request_tracking(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=2, max_overflow=0))
        c1 = pool.acquire()
        c2 = pool.acquire()
        pool.release(c1)
        pool.release(c2)
        stats = pool.stats
        assert stats["total_requests"] == 2
        assert stats["returns"] == 2

    def test_overflow_tracking(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=2))
        c1 = pool.acquire()
        c2 = pool.acquire()  # overflow
        stats = pool.stats
        assert stats["overflow_created"] == 1
        pool.release(c1)
        pool.release(c2)

    def test_timeout_tracking(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=1, max_overflow=0, timeout=0))
        c1 = pool.acquire()
        with pytest.raises(PoolExhaustedError):
            pool.acquire()
        assert pool.stats["timeout_events"] == 1
        pool.release(c1)


class TestThreadSafety:
    def test_concurrent_acquire_release(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=5, max_overflow=5, timeout=5))
        errors = []

        def worker():
            try:
                for _ in range(20):
                    conn = pool.acquire()
                    time.sleep(0.001)
                    pool.release(conn)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert errors == []
        assert pool.stats["total_requests"] == 200
        assert pool.stats["returns"] == 200


class TestConnectionContext:
    def test_basic_usage(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=2, max_overflow=0))
        with pool.connection() as conn:
            assert isinstance(conn, MockConnection)
        # connection should be released back
        assert pool.size == 2

    def test_releases_on_exception(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=2, max_overflow=0))
        with pytest.raises(ValueError):
            with pool.connection() as conn:
                raise ValueError("something broke")
        # should still be released even after exception
        assert pool.size == 2

    def test_nested_connections(self):
        pool = ConnectionPool(MockConnection, PoolConfig(pool_size=3, max_overflow=0))
        with pool.connection() as c1:
            with pool.connection() as c2:
                assert c1 is not c2
                assert pool.size == 1
            assert pool.size == 2
        assert pool.size == 3
