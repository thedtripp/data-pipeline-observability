"""Locate and import an adapter.

An adapter directory holds ``adapter/`` (exports ``ADAPTER``) and ``sim/``.
The same layout works in the factory repo (adapters/<name>/) and in a stamped
standalone repo (the repo root), so imports are absolute: ``import adapter``,
``from sim import ...``. One adapter is loaded per process.
"""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

_loaded = None


def load_adapter(adapter_dir):
    global _loaded
    adapter_dir = str(Path(adapter_dir).resolve())
    if _loaded is not None:
        if _loaded[0] != adapter_dir:
            raise RuntimeError("one adapter per process; already loaded " + _loaded[0])
        return _loaded[1]
    if adapter_dir not in sys.path:
        sys.path.insert(0, adapter_dir)
    module = importlib.import_module("adapter")
    _loaded = (adapter_dir, module.ADAPTER)
    return module.ADAPTER
