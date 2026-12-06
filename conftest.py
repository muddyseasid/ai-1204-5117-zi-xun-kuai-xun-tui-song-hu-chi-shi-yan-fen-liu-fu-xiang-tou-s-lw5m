"""Pytest bootstrap for the src-layout package.

The project is intentionally zero-third-party-dependency and is normally run with
``PYTHONPATH=src`` (see README.md / docs/SPEC.md).  This conftest makes a bare
``pytest`` invocation from the repository root resolve ``news_ab_sentinel`` from
``src/`` as well, without requiring an editable install.
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
