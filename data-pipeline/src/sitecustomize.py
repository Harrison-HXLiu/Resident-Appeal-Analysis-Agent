"""Keep the approved environment first while allowing missing pure-Python packages.

Phase1 runs with PYTHONNOUSERSITE=1 to prevent conflicting NumPy/scikit-learn
builds in the user site from shadowing the PulseWeave environment. Some required
packages (notably openpyxl) exist only in the user site, so they are appended as
a lowest-priority fallback. No package is installed or modified.
"""
from __future__ import annotations

import site
import sys

_user_site = site.getusersitepackages()
if _user_site and _user_site not in sys.path:
    sys.path.append(_user_site)
