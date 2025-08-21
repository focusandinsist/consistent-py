"""
Consistent hashing implementation with load balancing.
"""

import bisect
import math
from typing import List, Dict, Optional, Tuple, Union
from .member import Member
from .hasher import Hasher
from .threading_ext import RWLock


# Constants
DEFAULT_PARTITION_COUNT = 271
DEFAULT_REPLICATION_FACTOR = 20
DEFAULT_LOAD = 1.25


# Errors
class InsufficientMemberCountError(Exception):
    """Error returned when the number of members is insufficient."""
    pass


class InsufficientSpaceError(Exception):
    """Error returned when there's not enough space to distribute partitions."""
    pass


class Config:
    """Configuration that controls the consistent hashing package."""
    
    def __init__(self, hasher: Hasher, partition_count: int = DEFAULT_PARTITION_COUNT,
                 replication_factor: int = DEFAULT_REPLICATION_FACTOR, load: float = DEFAULT_LOAD):
        self.hasher = hasher
        self.partition_count = partition_count
        self.replication_factor = replication_factor
        self.load = load


class Consistent:
    """Consistent holds information about the members of the consistent hash ring."""
    
    def __init__(self, members: List[Member], config: Config):
        """Constructor."""
        self._lock = RWLock()
        
        # Set defaults
        if config.partition_count == 0:
            config.partition_count = DEFAULT_PARTITION_COUNT
        if config.replication_factor == 0:
            config.replication_factor = DEFAULT_REPLICATION_FACTOR
        if config.load == 0:
            config.load = DEFAULT_LOAD
        
        # Validate configuration
        self._validate_config(len(members), config)
        
        self.config = config
        self.hasher = config.hasher
        self.sorted_set: List[int] = []
        self.partition_count = config.partition_count
        self.loads: Dict[str, float] = {}
        self.members: Dict[str, Member] = {}
        self.partitions: Dict[int, Member] = {}
        self.ring: Dict[int, Member] = {}
        
        # Cache-related fields
        self.cached_members: List[Member] = []
        self.members_dirty = True
        
        # Initialize members
        for member in members:
            self._init_member(member)
        
        if members:
            self._distribute_partitions()
    
    @staticmethod
    def _validate_config(member_count: int, config: Config) -> None:
        """Validate configuration parameters."""
        if config.hasher is None:
            raise ValueError("hasher cannot be None")
        if member_count == 0:
            return  # Empty ring is valid
        
        # Check if the configuration can support the required partitions
        avg_load = config.partition_count / member_count * config.load
        max_load = math.ceil(avg_load)
        
        # Rough estimation: if average load per member exceeds virtual nodes per member significantly,
        # it might be difficult to distribute partitions
        if max_load > config.replication_factor * 2:
            raise ValueError(
                f"configuration may cause distribution issues: "
                f"partition_count={config.partition_count}, member_count={member_count}, "
                f"load={config.load} results in avg_load={max_load} per member"
            )
    
    def _init_member(self, member: Member) -> None:
        """Add a member to the hash ring during initialization."""
        for i in range(self.config.replication_factor):
            key = self._build_virtual_node_key(member.string(), i)
            h = self.hasher.sum64(key)
            self.ring[h] = member
            self.sorted_set.append(h)
        
        # Sort the hash values in ascending order
        self.sorted_set.sort()
        # Storing members in this map helps find backup members for a partition
        self.members[member.string()] = member
        # Mark the member cache as dirty
        self.members_dirty = True
    
    def _build_virtual_node_key(self, member_str: str, index: int) -> bytes:
        """Build virtual node key efficiently, avoiding format overhead."""
        index_str = str(index)
        return (member_str + index_str).encode('utf-8')
    
    # Core Public Methods - Member Management
    
    def add(self, member: Member) -> None:
        """Add a new member to the consistent hash ring."""
        # First, check if the member already exists (only needs a read lock)
        with self._lock.r_locked():
            if member.string() in self.members:
                return
        
        # Calculate the new partition distribution in temporary variables (no lock needed)
        new_partitions, new_loads = self._calculate_partitions_with_new_member(member)
        
        # Acquire the write lock to quickly update data structures
        with self._lock.w_locked():
            # Double-check if the member already exists
            if member.string() in self.members:
                return
            
            # Add the member to the ring
            self._add_to_ring(member)
            
            # Quickly update partition and load information
            self.partitions = new_partitions
            self.loads = new_loads
            self.members[member.string()] = member
            self.members_dirty = True
    
    def _calculate_partitions_with_new_member(self, new_member: Member) -> Tuple[Dict[int, Member], Dict[str, float]]:
        """Calculate the partition distribution after adding a new member."""
        with self._lock.r_locked():
            # Create a temporary ring and sorted set
            temp_ring = self.ring.copy()
            temp_sorted_set = self.sorted_set.copy()
            
            # Add the new member to the temporary ring
            for i in range(self.config.replication_factor):
                key = self._build_virtual_node_key(new_member.string(), i)
                h = self.hasher.sum64(key)
                temp_ring[h] = new_member
                temp_sorted_set.append(h)
            
            # Sort the temporary set
            temp_sorted_set.sort()
            
            # Calculate the new partition distribution, passing the correct number of members
            new_member_count = len(self.members) + 1
            return self._calculate_partitions_with_ring_and_member_count(
                temp_ring, temp_sorted_set, new_member_count
            )
    
    def _add_to_ring(self, member: Member) -> None:
        """Only add a member to the hash ring (without redistributing partitions)."""
        for i in range(self.config.replication_factor):
            key = self._build_virtual_node_key(member.string(), i)
            h = self.hasher.sum64(key)
            self.ring[h] = member
            self.sorted_set.append(h)
        
        # Sort the hash values in ascending order
        self.sorted_set.sort()
    
    def remove(self, member: Member) -> None:
        """Remove a member from the consistent hash ring."""
        self.remove_by_name(member.string())
    
    def remove_by_name(self, name: str) -> None:
        """Remove a member from the consistent hash ring by name."""
        # First, check if the member exists
        with self._lock.r_locked():
            if name not in self.members:
                return
        
        # Calculate the partition distribution after removing the member in temporary variables (no lock needed)
        new_partitions, new_loads = self._calculate_partitions_without_member(name)
        
        # Acquire the write lock to quickly update data structures
        with self._lock.w_locked():
            # Double-check if the member exists
            if name not in self.members:
                return
            
            # Remove the member from the ring
            self._remove_from_ring(name)
            
            # Quickly update partition and load information
            del self.members[name]
            self.members_dirty = True
            
            if len(self.members) == 0:
                self.partitions = {}
                self.loads = {}
                return
            
            self.partitions = new_partitions
            self.loads = new_loads

    def _calculate_partitions_without_member(self, member_name: str) -> Tuple[Dict[int, Member], Dict[str, float]]:
        """Calculate the partition distribution after removing a member."""
        with self._lock.r_locked():
            # Pre-calculate all hash values of the member to be deleted and store them in a set for quick lookup
            hashes_to_delete = set()
            for i in range(self.config.replication_factor):
                key = self._build_virtual_node_key(member_name, i)
                h = self.hasher.sum64(key)
                hashes_to_delete.add(h)

            # Create a temporary ring and sorted set
            temp_ring = {}
            temp_sorted_set = []

            # Iterate through ring only once, using the set to quickly check if deletion is needed
            for k, v in self.ring.items():
                if k not in hashes_to_delete:
                    # This node needs to be kept
                    temp_ring[k] = v
                    temp_sorted_set.append(k)

            # Sort the temporary set
            temp_sorted_set.sort()

            # Calculate the new partition distribution
            return self._calculate_partitions_with_ring_and_member_count(
                temp_ring, temp_sorted_set, len(self.members) - 1
            )

    def _remove_from_ring(self, name: str) -> None:
        """Only remove a member from the hash ring (without redistributing partitions)."""
        for i in range(self.config.replication_factor):
            key = self._build_virtual_node_key(name, i)
            h = self.hasher.sum64(key)
            if h in self.ring:
                del self.ring[h]
            self._del_slice(h)

    def _del_slice(self, val: int) -> None:
        """Remove a value from the sorted set efficiently."""
        # 1. 使用 bisect_left 高效定位 (O(log N))
        idx = bisect.bisect_left(self.sorted_set, val)

        # 2. 检查找到的是否是目标值
        if idx < len(self.sorted_set) and self.sorted_set[idx] == val:
            # 3. 直接按索引删除 (删除本身是 O(N)，但避免了额外的 O(N) 查找)
            self.sorted_set.pop(idx)

    # Core Public Methods - Key Location

    def locate_key(self, key: Union[bytes, str]) -> Optional[Member]:
        """Find the owner for a given key."""
        if not self.ring:
            return None

        with self._lock.r_locked():
            part_id = self._find_partition_id(key)
            return self._get_partition_owner(part_id)

    def _find_partition_id(self, key: Union[bytes, str]) -> int:
        """Return the partition ID for a given key."""
        hkey = self.hasher.sum64(key)
        return hkey % self.partition_count

    def get_closest_n(self, key: Union[bytes, str], count: int) -> List[Member]:
        """Return the N members closest to the key in the hash ring."""
        if count <= 0:
            return []

        with self._lock.r_locked():
            if count > len(self.members):
                raise InsufficientMemberCountError("insufficient number of members")

            part_id = self._find_partition_id(key)
            return self._get_closest_n(part_id, count)

    def get_closest_n_for_partition(self, part_id: int, count: int) -> List[Member]:
        """Return the N closest members for a given partition."""
        return self._get_closest_n(part_id, count)

    def _get_closest_n(self, part_id: int, count: int) -> List[Member]:
        """Get the N closest members."""
        if count > len(self.members):
            raise InsufficientMemberCountError("insufficient number of members")

        if not self.sorted_set:
            raise InsufficientMemberCountError("insufficient number of members")

        # Get the partition owner to determine the starting key
        owner = self._get_partition_owner(part_id)
        if owner is None:
            raise InsufficientMemberCountError("insufficient number of members")

        # Hash the owner's name to find a starting position on the ring that corresponds to the owner itself.
        # This ensures the traversal for replicas starts from the primary member.
        owner_key = self.hasher.sum64(owner.string())

        # Use binary search to find the starting position in the sorted ring
        start_idx = bisect.bisect_left(self.sorted_set, owner_key)

        # If didn't find an exact match or went past the end, wrap around
        if start_idx >= len(self.sorted_set):
            start_idx = 0

        # Collect unique members by traversing the ring clockwise
        result = []
        seen = set()
        idx = start_idx

        while len(result) < count and len(seen) < len(self.members):
            hash_val = self.sorted_set[idx]
            member = self.ring[hash_val]
            member_key = member.string()

            # Add member if haven't seen it before
            if member_key not in seen:
                result.append(member)
                seen.add(member_key)

            # Move to next virtual node (with wraparound)
            idx += 1
            if idx >= len(self.sorted_set):
                idx = 0

        return result



    def _get_partition_owner(self, part_id: int) -> Optional[Member]:
        """Return the owner of a given partition (not thread-safe)."""
        return self.partitions.get(part_id)

    # Core Public Methods - State Query

    def get_members(self) -> List[Member]:
        """Return a thread-safe copy of the members. Return an empty Member list if there are no members."""
        # First, try to check the cache with a read lock
        with self._lock.r_locked():
            if not self.members_dirty and self.cached_members:
                return self._clone_members(self.cached_members)

        # Acquire the write lock to update the cache
        with self._lock.w_locked():
            # After acquiring the write lock, check again if cache was updated
            if not self.members_dirty and self.cached_members:
                return self._clone_members(self.cached_members)

            # Create a thread-safe copy of the member list using clone()
            members = []
            for member in self.members.values():
                members.append(member.clone())

            # Update the cache with original members (not cloned)
            self.cached_members = list(self.members.values())
            self.members_dirty = False

            return members

    def _clone_members(self, members: List[Member]) -> List[Member]:
        """Create a deep copy of the member list."""
        return [member.clone() for member in members]

    def load_distribution(self) -> Dict[str, float]:
        """Expose the load distribution of members."""
        with self._lock.r_locked():
            # Create a thread-safe copy
            return self.loads.copy()

    def average_load(self) -> float:
        """Expose the current average load."""
        with self._lock.r_locked():
            return self._average_load()

    def _average_load(self) -> float:
        """Calculate the average load (internal method)."""
        if not self.members:
            return 0.0

        avg_load = self.partition_count / len(self.members) * self.config.load
        return math.ceil(avg_load)

    # Internal Methods - Partition Distribution

    def _distribute_partitions(self) -> None:
        """Distribute the partitions."""
        loads = {}
        partitions = {}

        for part_id in range(self.partition_count):
            # Convert partition ID to bytes (little endian)
            bs = part_id.to_bytes(8, byteorder='little')
            key = self.hasher.sum64(bs)
            idx = bisect.bisect_left(self.sorted_set, key)
            if idx >= len(self.sorted_set):
                idx = 0
            self._distribute_with_load(part_id, idx, partitions, loads)

        self.partitions = partitions
        self.loads = loads

    def _distribute_with_load(self, part_id: int, idx: int,
                             partitions: Dict[int, Member], loads: Dict[str, float]) -> None:
        """Distribute partitions based on load."""
        avg_load = self._average_load()
        count = 0

        while True:
            count += 1
            if count >= len(self.sorted_set):
                # You need to reduce the partition count, increase the member count, or increase the load factor.
                raise InsufficientSpaceError(
                    f"partition {part_id} cannot be assigned after {count} attempts "
                    f"(avg_load={avg_load}, members={len(self.members)}, virtual_nodes={len(self.sorted_set)})"
                )

            hash_val = self.sorted_set[idx]
            member = self.ring[hash_val]
            load = loads.get(member.string(), 0.0)

            if load + 1 <= avg_load:
                partitions[part_id] = member
                loads[member.string()] = load + 1
                return

            idx += 1
            if idx >= len(self.sorted_set):
                idx = 0

    def _calculate_partitions_with_ring_and_member_count(
        self, ring: Dict[int, Member], sorted_set: List[int], member_count: int
    ) -> Tuple[Dict[int, Member], Dict[str, float]]:
        """Calculate the partition distribution using the given ring and member count."""
        loads = {}
        partitions = {}

        if member_count == 0:
            return partitions, loads

        # Calculate the average load
        avg_load = self.partition_count / member_count * self.config.load
        avg_load = math.ceil(avg_load)

        for part_id in range(self.partition_count):
            # Convert partition ID to bytes (little endian)
            bs = part_id.to_bytes(8, byteorder='little')
            key = self.hasher.sum64(bs)
            idx = bisect.bisect_left(sorted_set, key)
            if idx >= len(sorted_set):
                idx = 0

            # Allocate the partition, considering load balancing
            count = 0
            while True:
                count += 1
                if count >= len(sorted_set):
                    raise InsufficientSpaceError(
                        f"failed to assign partition {part_id} "
                        f"(avg_load={avg_load}, members={member_count}, virtual_nodes={len(sorted_set)})"
                    )

                hash_val = sorted_set[idx]
                member = ring[hash_val]
                load = loads.get(member.string(), 0.0)

                if load + 1 <= avg_load:
                    partitions[part_id] = member
                    loads[member.string()] = load + 1
                    break

                idx += 1
                if idx >= len(sorted_set):
                    idx = 0

        return partitions, loads


# Factory function
def new(members: List[Member], config: Config) -> Consistent:
    """Create and return a new Consistent object."""
    return Consistent(members, config)
