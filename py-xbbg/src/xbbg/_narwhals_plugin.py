"""Narwhals plugin entry point for xbbg native Arrow objects.

Narwhals imports this module and calls ``is_native`` for every object it does not
recognize, in any environment that has xbbg installed. Importing it must not load
the native extension, which needs a Bloomberg runtime.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ._arrow import is_arrow_record_batch, is_arrow_table

if TYPE_CHECKING:
    from ._narwhals_impl import XbbgNamespace

NATIVE_PACKAGE = "xbbg"


def is_native(native_object: object, /) -> bool:
    """Return whether ``native_object`` is an xbbg Arrow object."""
    return is_arrow_table(native_object) or is_arrow_record_batch(native_object)


def __narwhals_namespace__(version: Any) -> XbbgNamespace:
    """Return the Narwhals namespace backing xbbg native Arrow frames."""
    from ._narwhals_impl import XbbgNamespace  # loads the native extension

    return XbbgNamespace(version=version)
