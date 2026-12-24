"""The native extension, for code that never calls Bloomberg.

``from xbbg import _core`` also loads the Bloomberg runtime, and raises ``ImportError`` where there is none.
Exception classes, Arrow carriers, argument checks and the ``ext_*`` helpers live in the same extension but
never use that runtime. Code that needs only those imports ``_core`` from here, so it works without Bloomberg.

Both names are one module object: the runtime loads into it when ``xbbg._core`` is first imported, which every
engine start does. Import ``xbbg._core`` for anything that reaches the Bloomberg SDK, because those native
functions fail until the runtime is loaded.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from . import _core_guard

if TYPE_CHECKING:
    from . import _core
else:
    _core = _core_guard.import_without_runtime()


def __getattr__(name: str) -> Any:
    """Resolve lazily exported names, such as ``xbbg.ArrowTable``, on the extension."""
    return getattr(_core, name)
