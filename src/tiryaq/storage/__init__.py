"""Delta tables, and the only two ways to write them: freely, or under a fenced lease."""
from .fence import Fenced, Lease, LeaseHeld
from .lake import Lake

__all__ = ["Fenced", "Lake", "Lease", "LeaseHeld"]
