"""Business backend for the RADS Phase 5.0 product.

The backend owns the only authoritative export-task store and report artifact
store. It never recomputes statistics: every number comes from the frozen
data service.
"""

__all__ = ["config", "repositories", "services", "api"]
