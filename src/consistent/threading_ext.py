"""
Threading extensions for consistent hashing.
"""

import threading
from contextlib import contextmanager
from typing import Generator


class RWLock:
    """Reader-Writer lock implementation.

    This lock ensures thread safety by allowing multiple concurrent readers
    or a single writer. However, due to Python's Global Interpreter Lock (GIL),
    CPU-intensive operations (like hash calculations) cannot achieve true
    parallelism across multiple cores, even with this lock.

    The lock is primarily useful for:
    - Ensuring data consistency in multi-threaded environments
    - Allowing concurrent read access to shared data structures
    - Preventing race conditions during write operations
    """
    
    def __init__(self):
        self._read_ready = threading.Condition(threading.RLock())
        self._readers = 0
    
    @contextmanager
    def r_locked(self) -> Generator[None, None, None]:
        """Acquire read lock."""
        self.acquire_read()
        try:
            yield
        finally:
            self.release_read()
    
    @contextmanager
    def w_locked(self) -> Generator[None, None, None]:
        """Acquire write lock."""
        self.acquire_write()
        try:
            yield
        finally:
            self.release_write()
    
    def acquire_read(self):
        """Acquire read lock."""
        self._read_ready.acquire()
        try:
            self._readers += 1
        finally:
            self._read_ready.release()
    
    def release_read(self):
        """Release read lock."""
        self._read_ready.acquire()
        try:
            self._readers -= 1
            if self._readers == 0:
                self._read_ready.notifyAll()
        finally:
            self._read_ready.release()
    
    def acquire_write(self):
        """Acquire write lock."""
        self._read_ready.acquire()
        while self._readers > 0:
            self._read_ready.wait()
    
    def release_write(self):
        """Release write lock."""
        self._read_ready.release()



