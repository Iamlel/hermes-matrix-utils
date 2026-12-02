"""Load the repository root as the ``matrix_utils`` package for tests.

Hermes installs the repository root directly as a plugin directory (``plugin.yaml``, ``__init__.py``,
``newroom.py``, ``command_discovery.py`` at root) and loads it as a Python package so relative imports
(``from .newroom import ...``) work. Registering the root under ``matrix_utils`` reproduces that package
layout regardless of the checkout directory name (for example ``hermes-matrix-utils``).
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def ensure_plugin_package() -> None:
    if "matrix_utils" in sys.modules:
        return
    spec = importlib.util.spec_from_file_location(
        "matrix_utils",
        ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)],
    )
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load matrix_utils package from {ROOT}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["matrix_utils"] = module
    spec.loader.exec_module(module)


ensure_plugin_package()
