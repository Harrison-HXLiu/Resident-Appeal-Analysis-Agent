"""Phase 2.5 data-hardening experiments and RC1 candidate utilities.

This package never mutates the sealed Phase 2 candidate by import.  Runtime
entry points are explicit and write only to caller-supplied evidence or
experiment directories.
"""

__version__ = "0.1.0-rc1"
