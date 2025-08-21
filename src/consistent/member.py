"""
Member interface and GatewayMember implementation for consistent hashing.
"""

from abc import ABC, abstractmethod
from typing import Any


class Member(ABC):
    """Member interface for consistent hash ring."""
    
    @abstractmethod
    def string(self) -> str:
        """Return string representation of member."""
        pass
    
    @abstractmethod
    def clone(self) -> 'Member':
        """Create deep copy of member, ensure concurrent safety."""
        pass


class GatewayMember(Member):
    """GatewayMember implementation."""
    
    def __init__(self, id: str, host: str, port: int):
        """Create new gateway member."""
        self.id = id
        self.host = host
        self.port = port
    
    def clone(self) -> 'GatewayMember':
        """Creates and returns a deep copy of the GatewayMember as a Member."""
        return GatewayMember(self.id, self.host, self.port)
    
    def string(self) -> str:
        """Returns the string representation of GatewayMember in the form "ID:Host:Port"."""
        return f"{self.id}:{self.host}:{self.port}"
    
    def get_id(self) -> str:
        """Get gateway ID."""
        return self.id
    
    def get_host(self) -> str:
        """Get host address."""
        return self.host
    
    def get_port(self) -> int:
        """Get port number."""
        return self.port
    
    def get_address(self) -> str:
        """Returns the network address of the GatewayMember in the form "Host:Port"."""
        return f"{self.host}:{self.port}"


def new_gateway_member(id: str, host: str, port: int) -> GatewayMember:
    """Create new gateway member."""
    return GatewayMember(id, host, port)
