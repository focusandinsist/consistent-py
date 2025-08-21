"""
Hasher implementations for consistent hashing.
"""

import hashlib
import threading
from abc import ABC, abstractmethod
from typing import Union

# Try to import high-performance CRC64 implementation
try:
    import crc64iso
    _HAS_FAST_CRC64 = True
except ImportError:
    _HAS_FAST_CRC64 = False


class Hasher(ABC):
    """Hasher interface for generating 64-bit unsigned hash."""
    
    @abstractmethod
    def sum64(self, data: Union[bytes, str]) -> int:
        """Generate 64-bit unsigned hash for given data."""
        pass


class CRC64Hasher(Hasher):
    """CRC64Hasher implementation using CRC64 ISO polynomial."""

    # CRC64 ISO polynomial
    _CRC64_ISO_POLY = 0xD800000000000000
    _table = None
    _table_lock = threading.Lock()  # Class-level lock for thread-safe initialization

    def __init__(self):
        """Create new CRC64 hasher."""
        if CRC64Hasher._table is None:
            with CRC64Hasher._table_lock:
                # Double-checked locking pattern for thread safety
                if CRC64Hasher._table is None:
                    CRC64Hasher._table = self._get_crc64_table()
    
    @classmethod
    def _get_crc64_table(cls) -> list:
        """Returns a CRC64 ISO table."""
        if cls._table is not None:
            return cls._table
        
        table = [0] * 256
        for i in range(256):
            crc = i
            for _ in range(8):
                if crc & 1:
                    crc = (crc >> 1) ^ cls._CRC64_ISO_POLY
                else:
                    crc >>= 1
            table[i] = crc & 0xFFFFFFFFFFFFFFFF
        
        cls._table = table
        return table
    
    def sum64(self, data: Union[bytes, str]) -> int:
        """Calculate 64-bit CRC64 hash."""
        if isinstance(data, str):
            data = data.encode('utf-8')

        # Use high-performance C extension if available
        if _HAS_FAST_CRC64:
            return crc64iso.crc64(data)

        # Fallback to pure Python implementation
        crc = 0xFFFFFFFFFFFFFFFF
        for byte in data:
            crc = self._table[(crc ^ byte) & 0xFF] ^ (crc >> 8)

        return (crc ^ 0xFFFFFFFFFFFFFFFF) & 0xFFFFFFFFFFFFFFFF


class FNVHasher(Hasher):
    """FNVHasher implementation using FNV-1a algorithm."""
    
    # FNV-1a constants
    _FNV_OFFSET_BASIS = 14695981039346656037
    _FNV_PRIME = 1099511628211
    
    def __init__(self):
        """Create new FNV hasher."""
        pass
    
    def sum64(self, data: Union[bytes, str]) -> int:
        """Calculate 64-bit FNV hash."""
        if isinstance(data, str):
            data = data.encode('utf-8')
        
        hash_value = self._FNV_OFFSET_BASIS
        for byte in data:
            hash_value ^= byte
            hash_value = (hash_value * self._FNV_PRIME) & 0xFFFFFFFFFFFFFFFF
        
        return hash_value


def new_crc64_hasher() -> CRC64Hasher:
    """Create new CRC64 hasher."""
    return CRC64Hasher()


def new_fnv_hasher() -> FNVHasher:
    """Create new FNV hasher."""
    return FNVHasher()
