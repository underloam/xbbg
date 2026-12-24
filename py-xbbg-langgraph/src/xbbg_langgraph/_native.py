"""xbbg's native helpers, without the Bloomberg runtime where xbbg can load them alone."""

from __future__ import annotations

from typing import Any


def native_helpers() -> Any:
    """Return xbbg's native module, for helpers that never call Bloomberg.

    xbbg 1.9 and earlier load the Bloomberg runtime together with that module, so there these
    helpers still need one.
    """
    try:
        from xbbg._native import _core
    except ModuleNotFoundError:
        from xbbg import _core
    return _core
