"""Thread-safe connection pool with overflow, timeouts, and statistics."""

from __future__ import annotations

import queue
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Protocol


class ConnectionLike(Protocol):
    """Protocol for objects managed by the pool."""

    def close(self) -> None: ...


class PoolExhaustedError(Exception):
    """Raised when a connection cannot be obtained within the timeout.

    Attributes:
        pool_size: Configured base pool size.
        max_overflow: Configured maximum overflow connections.
        wait_time: How long the caller waited (seconds).
    """

    def __init__(
        self,
        message: str,
        pool_size: int = 0,
        max_overflow: int = 0,
        wait_time: float = 0.0,
    ):
        super().__init__(message)
        self.pool_size = pool_size
        self.max_overflow = max_overflow
        self.wait_time = wait_time


@dataclass
class PoolConfig:
    """Configuration for a connection pool.

    Parameters
    ----------
    pool_size:
        Number of persistent connections to maintain.
    max_overflow:
        Additional connections allowed beyond pool_size.
        ``0`` means no overflow.  ``-1`` means unlimited.
    timeout:
        Seconds to wait for a connection.  ``None`` means wait forever.
        ``0`` means fail immediately if no connection is available.
    """

    pool_size: int = 5
    max_overflow: int = 10
    timeout: float | None = 30.0

    def __post_init__(self) -> None:
        if self.pool_size < 1:
            raise ValueError("pool_size must be >= 1")
        if self.max_overflow < -1:
            raise ValueError("max_overflow must be >= -1 (use -1 for unlimited)")
        if self.timeout is not None and self.timeout < 0:
            raise ValueError("timeout must be >= 0 or None")


class ConnectionPool:
    """Thread-safe connection pool with overflow and timeout support.

    Parameters
    ----------
    factory:
        Callable that creates a new connection.
    config:
        Pool configuration.

    Examples
    --------
    >>> import sqlite3
    >>> pool = ConnectionPool(lambda: sqlite3.connect(":memory:"))
    >>> conn = pool.acquire()
    >>> pool.release(conn)
    >>> pool.close_all()
    """

    def __init__(
        self,
        factory: Callable[[], Any],
        config: PoolConfig | None = None,
    ):
        self._factory = factory
        self._config = config or PoolConfig()
        self._pool: queue.Queue[Any] = queue.Queue(maxsize=self._config.pool_size)
        self._lock = threading.Lock()
        self._overflow_count = 0
        self._total_created = 0
        self._closed = False

        # Statistics
        self._stats_lock = threading.Lock()
        self._stats: dict[str, int | float] = {
            "total_requests": 0,
            "total_created": 0,
            "overflow_created": 0,
            "timeout_events": 0,
            "returns": 0,
        }

        # Pre-fill pool
        for _ in range(self._config.pool_size):
            conn = self._factory()
            self._pool.put(conn)
            self._total_created += 1
            self._stats["total_created"] += 1

    @property
    def stats(self) -> dict[str, int | float]:
        with self._stats_lock:
            return dict(self._stats)

    @property
    def size(self) -> int:
        """Current number of idle connections in the pool."""
        return self._pool.qsize()

    @property
    def overflow_count(self) -> int:
        """Current number of overflow connections checked out."""
        with self._lock:
            return self._overflow_count

    def acquire(self, timeout: float | None = ...) -> Any:  # type: ignore[assignment]
        """Acquire a connection from the pool.

        Parameters
        ----------
        timeout:
            Override the pool-level timeout for this call.
            Use ``None`` for infinite wait, or pass a float.

        Returns
        -------
        A connection object.

        Raises
        ------
        PoolExhaustedError
            If no connection is available within the timeout.
        RuntimeError
            If the pool has been closed.
        """
        if self._closed:
            raise RuntimeError("Pool is closed")

        with self._stats_lock:
            self._stats["total_requests"] += 1

        effective_timeout = self._config.timeout if timeout is ... else timeout

        # Try to get from pool (non-blocking first)
        try:
            return self._pool.get_nowait()
        except queue.Empty:
            pass

        # Try overflow
        with self._lock:
            can_overflow = (
                self._config.max_overflow == -1
                or self._overflow_count < self._config.max_overflow
            )
            if can_overflow:
                self._overflow_count += 1
                with self._stats_lock:
                    self._stats["overflow_created"] += 1
                    self._stats["total_created"] += 1
                return self._factory()

        # Wait for a returned connection
        start = time.monotonic()
        try:
            if effective_timeout is None:
                conn = self._pool.get(block=True)
            elif effective_timeout == 0:
                raise queue.Empty
            else:
                conn = self._pool.get(block=True, timeout=effective_timeout)
            return conn
        except queue.Empty:
            wait_time = time.monotonic() - start
            with self._stats_lock:
                self._stats["timeout_events"] += 1
            raise PoolExhaustedError(
                f"Could not acquire connection within {effective_timeout}s",
                pool_size=self._config.pool_size,
                max_overflow=self._config.max_overflow,
                wait_time=wait_time,
            )

    def release(self, conn: Any) -> None:
        """Return a connection to the pool.

        If the pool is full (overflow connection), the connection is closed.
        """
        if self._closed:
            self._close_conn(conn)
            return

        with self._stats_lock:
            self._stats["returns"] += 1

        try:
            self._pool.put_nowait(conn)
        except queue.Full:
            # Overflow connection - close it
            with self._lock:
                self._overflow_count = max(0, self._overflow_count - 1)
            self._close_conn(conn)

    def close_all(self) -> None:
        """Close all connections and shut down the pool."""
        self._closed = True
        while not self._pool.empty():
            try:
                conn = self._pool.get_nowait()
                self._close_conn(conn)
            except queue.Empty:
                break

    @staticmethod
    def _close_conn(conn: Any) -> None:
        try:
            conn.close()
        except Exception:
            pass

    def connection(self, timeout: float | None = ...) -> "_ConnectionContext":  # type: ignore[assignment]
        """Context manager that acquires and auto-releases a connection.

        Usage::

            with pool.connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT 1")
            # conn is automatically released back to the pool
        """
        return _ConnectionContext(self, timeout)

    def __enter__(self) -> ConnectionPool:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close_all()

    def __repr__(self) -> str:
        return (
            f"ConnectionPool(size={self.size}, "
            f"overflow={self.overflow_count}, "
            f"config={self._config})"
        )


class _ConnectionContext:
    """Context manager returned by :meth:`ConnectionPool.connection`."""

    __slots__ = ("_pool", "_timeout", "_conn")

    def __init__(self, pool: ConnectionPool, timeout: float | None) -> None:
        self._pool = pool
        self._timeout = timeout
        self._conn: Any = None

    def __enter__(self) -> Any:
        self._conn = self._pool.acquire(self._timeout)
        return self._conn

    def __exit__(self, *args: Any) -> None:
        if self._conn is not None:
            self._pool.release(self._conn)
            self._conn = None
