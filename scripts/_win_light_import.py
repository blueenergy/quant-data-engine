"""Lightweight ``quant_data_engine`` package stub for the native Windows host.

The Windows-native QMT scripts (``run_index_quote_poller.py`` and
``qmt_quote_supervisor.py``) only need ``quant_data_engine.bridges.bigqmt``
(the SQL1 shared-memory client) plus ``pymongo``. Importing the real
``quant_data_engine/__init__.py`` drags in every adapter and pipeline
(pandas/pytdx/tushare/...), none of which are installed next to the QMT
client. Register a bare package module that carries the package path so
submodule imports work without executing the re-export wall.
"""
from __future__ import annotations

import sys
import types
from pathlib import Path

PACKAGE_NAME = "quant_data_engine"


def install(src_dir: str | Path) -> None:
    if PACKAGE_NAME in sys.modules:
        return
    src = Path(src_dir)
    package = types.ModuleType(PACKAGE_NAME)
    package.__path__ = [str(src / PACKAGE_NAME)]
    package.__package__ = PACKAGE_NAME
    sys.modules[PACKAGE_NAME] = package
