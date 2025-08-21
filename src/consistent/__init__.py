"""
Python Consistent Hash Library

A high-performance Python implementation of consistent hashing with load balancing.
"""

from .member import Member, GatewayMember, new_gateway_member
from .hasher import Hasher, CRC64Hasher, FNVHasher, new_crc64_hasher, new_fnv_hasher
from .consistent import (
    Consistent, Config, new,
    InsufficientMemberCountError, InsufficientSpaceError,
    DEFAULT_PARTITION_COUNT, DEFAULT_REPLICATION_FACTOR, DEFAULT_LOAD
)

__version__ = "1.0.0"
__author__ = "Consistent Hash Team"

__all__ = [
    # Constants
    "DEFAULT_PARTITION_COUNT",
    "DEFAULT_REPLICATION_FACTOR", 
    "DEFAULT_LOAD",
    
    # Exceptions
    "InsufficientMemberCountError",
    "InsufficientSpaceError",
    
    # Interfaces
    "Member",
    "Hasher",
    
    # Implementations
    "GatewayMember",
    "CRC64Hasher",
    "FNVHasher",
    "Consistent",
    "Config",
    
    # Factory functions
    "new_gateway_member",
    "new_crc64_hasher",
    "new_fnv_hasher",
    "new",
]
