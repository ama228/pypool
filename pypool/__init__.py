"""PyPool - A thread-safe connection pool with overflow and timeout management."""

from .pool import ConnectionPool, PoolExhaustedError, PoolConfig

__version__ = "0.1.0"
__all__ = ["ConnectionPool", "PoolExhaustedError", "PoolConfig"]
