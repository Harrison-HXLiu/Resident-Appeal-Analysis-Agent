"""Phase 4.2 product package: V3 facts, statistics, city briefs, API and release.

All filesystem access is resolved through :mod:`national_agent.phase42.config`,
which is driven by environment variables and a YAML config file. No module in
this package may reference a machine-specific absolute path.
"""

__all__ = ["config", "dates", "geo", "labels", "facts"]
