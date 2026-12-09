"""Refuse a native ``xbbg._core`` that was built for a different xbbg.

pip and conda install the Python files and the extension together, so an installed
extension whose stamped ``__version__`` differs from the version setuptools-scm wrote
into ``xbbg/_version.py`` came from another build: an interrupted upgrade, pip and
conda installing over each other, or a binary left behind by an earlier install. An
editable install keeps whichever extension was last compiled into the source tree
while ``git pull`` updates the Python sources, and its ``_version.py`` is as old as
that extension, so in a source checkout the extension's build commit is compared with
the checkout's ``HEAD`` instead.

The finder also loads the Bloomberg runtime right after the extension imports (the extension
itself links no Bloomberg code, so it always imports), so ``import xbbg`` itself never touches
the SDK and a missing runtime surfaces as one ``ImportError`` with the search help.
"""

from __future__ import annotations

from importlib.machinery import ExtensionFileLoader, PathFinder
from pathlib import Path
import sys
import threading
from typing import TYPE_CHECKING
import warnings

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from importlib.machinery import ModuleSpec
    from types import ModuleType

# Set while ``import_without_runtime`` executes the extension on this thread.
_deferral = threading.local()
# Holds an executed, verified extension loaded without a Bloomberg runtime so it is
# never published to ``sys.modules`` or ``xbbg._core`` until a runtime actually loads.
_private_core_lock = threading.RLock()
_private_core: ModuleType | None = None
_private_core_path: str | None = None

CORE_MODULE = "xbbg._core"
_PACKAGE_DIR = Path(__file__).resolve().parent
_NATIVE_IMPORT_ERROR_MARKERS = (
    "DLL load failed",
    "cannot open shared object file",
    "image not found",
    "Library not loaded",
)


def is_native_import_error(error: ImportError) -> bool:
    """Distinguish a missing native library from an outdated loaded extension."""
    message = str(error)
    native_loader_error = any(marker in message for marker in _NATIVE_IMPORT_ERROR_MARKERS) and (
        "_core" in message or "xbbg" in message
    )
    # Missing helper names mean the extension loaded but is outdated. Callers
    # must not silently replace those failures with an unavailable-core fallback.
    return not message.startswith("cannot import name") and (
        error.name == "xbbg._core" or "No module named 'xbbg._core'" in message or native_loader_error
    )


def install(distribution_version: str | None, *, load_runtime: Callable[[ModuleType], None]) -> None:
    """Verify ``xbbg._core`` on every import path, including ``from xbbg._core import ...``.

    Args:
        distribution_version: Version written into ``xbbg/_version.py`` at build time, or ``None`` without one.
        load_runtime: Loads the Bloomberg runtime into the process once the extension has loaded
            (``xbbg._sdk.load_runtime``); passed in so this module never imports ``_sdk``.
    """
    global _private_core, _private_core_path
    with _private_core_lock:
        _private_core = None
        _private_core_path = None
    sys.meta_path[:] = [finder for finder in sys.meta_path if not getattr(finder, "xbbg_core_guard", False)]
    sys.meta_path.insert(0, _CoreFinder(distribution_version, load_runtime))


def verify_core(core: ModuleType, *, distribution_version: str | None, package_dir: Path = _PACKAGE_DIR) -> None:
    """Check that a freshly loaded ``xbbg._core`` belongs to the xbbg in ``package_dir``.

    Raises:
        ImportError: An installed extension was built for another xbbg version.
    """
    checkout = _source_checkout(package_dir)
    if checkout is not None:
        _warn_if_built_from_other_commit(core, checkout)
        return
    built_for = getattr(core, "__version__", None)
    if distribution_version is None or built_for == distribution_version:
        return
    raise ImportError(
        f"xbbg._core ({getattr(core, '__file__', None) or 'native extension'}) was built for xbbg {built_for}, "
        f"but the installed xbbg is {distribution_version}: the native extension and the Python package come "
        f"from different builds. Reinstall xbbg {distribution_version} with the tool that installed it, e.g. "
        f'`pip install --force-reinstall --no-deps "xbbg=={distribution_version}"` or '
        f'`conda install --force-reinstall "xbbg={distribution_version}"`.'
    )


def _source_checkout(package_dir: Path) -> Path | None:
    """Return the repository root when xbbg is imported from its own source tree."""
    src = package_dir.parent
    if src.name != "src" or src.parent.name != "py-xbbg":
        return None
    root = src.parent.parent
    return root if (root / ".git").exists() else None


def _checkout_head(root: Path) -> str | None:
    """Resolve the checkout's ``HEAD`` commit from ``.git`` files, without running git."""
    git_dir = root / ".git"
    try:
        if git_dir.is_file():  # linked worktree: "gitdir: <path>"
            git_dir = root / git_dir.read_text(encoding="utf-8").partition("gitdir:")[2].strip()
        head = (git_dir / "HEAD").read_text(encoding="utf-8").strip()
        if not head.startswith("ref: "):
            return head or None  # detached HEAD
        ref = head.removeprefix("ref: ")
        common_dir = git_dir
        if (git_dir / "commondir").is_file():
            common_dir = git_dir / (git_dir / "commondir").read_text(encoding="utf-8").strip()
        for base in (git_dir, common_dir):
            if (base / ref).is_file():
                return (base / ref).read_text(encoding="utf-8").strip()
        for line in (common_dir / "packed-refs").read_text(encoding="utf-8").splitlines():
            commit, _, name = line.partition(" ")
            if name == ref:
                return commit
    except OSError:
        return None
    return None


def _warn_if_built_from_other_commit(core: ModuleType, checkout: Path) -> None:
    head = _checkout_head(checkout)
    if head is None:
        return
    build_info = getattr(core, "__build_info__", None)
    built_from = build_info.get("gitCommit") if isinstance(build_info, dict) else None
    if built_from == head:
        return
    origin = f"commit {built_from[:10]}" if built_from and built_from != "unknown" else "an unrecorded commit"
    warnings.warn(
        f"xbbg._core in this source checkout was built from {origin}, but the checkout is at {head[:10]}, "
        "so the native extension may not match the Python sources. Rebuild it with `pixi run install` "
        "(or `pip install -e .`).",
        RuntimeWarning,
        stacklevel=2,
    )


class _CoreFinder:
    """Find ``xbbg._core`` like the default path finder, verifying it once it has loaded.

    ``sys.meta_path`` only requires ``find_spec``; subclassing ``importlib.abc.MetaPathFinder``
    would import ``importlib.resources`` (25-50 ms) on every ``import xbbg``.
    """

    xbbg_core_guard = True

    def __init__(self, distribution_version: str | None, load_runtime: Callable[[ModuleType], None]) -> None:
        self._distribution_version = distribution_version
        self._load_runtime = load_runtime

    def find_spec(
        self, fullname: str, path: Sequence[str] | None, target: ModuleType | None = None
    ) -> ModuleSpec | None:
        if fullname != CORE_MODULE:
            return None
        spec = PathFinder.find_spec(fullname, path, target)
        if spec is not None and isinstance(spec.loader, ExtensionFileLoader):
            spec.loader = _VerifiedCoreLoader(
                fullname, spec.loader.path, self._distribution_version, self._load_runtime
            )
        return spec


class _VerifiedCoreLoader(ExtensionFileLoader):
    """Extension loader that rejects a binary built for another xbbg and then loads the runtime.

    The extension links no Bloomberg code, so it always imports; the runtime is loaded into the
    process right after, with the one search order of ``xbbg-sdk`` (see ``xbbg._sdk``).
    """

    def __init__(
        self, name: str, path: str, distribution_version: str | None, load_runtime: Callable[[ModuleType], None]
    ) -> None:
        super().__init__(name, path)
        self._distribution_version = distribution_version
        self._load_runtime = load_runtime

    def create_module(self, spec: ModuleSpec) -> ModuleType:
        with _private_core_lock:
            if _private_core is not None and _private_core_path == self.path:
                return _private_core
        return super().create_module(spec)

    def exec_module(self, module: ModuleType) -> None:
        global _private_core, _private_core_path
        with _private_core_lock:
            already_initialized = module is _private_core and _private_core_path == self.path
            if not already_initialized:
                super().exec_module(module)
                verify_core(module, distribution_version=self._distribution_version)
                if getattr(module, "__file__", None) == self.path and _private_core is None:
                    _private_core = module
                    _private_core_path = self.path
        if getattr(_deferral, "active", False):
            return
        self._load_runtime(module)
        with _private_core_lock:
            if module is _private_core:
                _private_core = None
                _private_core_path = None


def peek_core() -> ModuleType | None:
    """Return an already-loaded ``xbbg._core`` (published or private) without importing it."""
    existing = sys.modules.get(CORE_MODULE)
    if existing is not None and not getattr(getattr(existing, "__spec__", None), "_initializing", False):
        return existing
    with _private_core_lock:
        return _private_core


def import_without_runtime() -> ModuleType:
    """Load the verified ``xbbg._core`` without loading the Bloomberg runtime or publishing it.

    ``get_sdk_info``, ``set_sdk_path``, ``provision_sdk``, ``installed_sdks``,
    ``default_sdk_cache_dir`` and ``xbbg.sdk`` read SDK helpers from the extension when no
    runtime is loaded yet. Loading the extension privately keeps ``sys.modules['xbbg._core']``
    and ``xbbg._core`` unpublished until a runtime actually loads, so another thread importing
    ``xbbg._core`` never observes a runtime-less extension.
    """
    existing = sys.modules.get(CORE_MODULE)
    if existing is not None and not getattr(getattr(existing, "__spec__", None), "_initializing", False):
        return existing

    import importlib.util

    global _private_core, _private_core_path
    with _private_core_lock:
        existing = sys.modules.get(CORE_MODULE)
        if existing is not None and not getattr(getattr(existing, "__spec__", None), "_initializing", False):
            return existing
        if _private_core is not None:
            return _private_core
        spec = importlib.util.find_spec(CORE_MODULE)
        if spec is None or spec.loader is None:
            raise ModuleNotFoundError(f"No module named {CORE_MODULE!r}", name=CORE_MODULE)
        module = importlib.util.module_from_spec(spec)
        previous = getattr(_deferral, "active", False)
        _deferral.active = True
        try:
            spec.loader.exec_module(module)
        finally:
            _deferral.active = previous
        _private_core = module
        _private_core_path = getattr(spec.loader, "path", None)
        return module


def forget_core(core: ModuleType) -> None:
    """Drop an imported ``xbbg._core`` that has no runtime, so the next import loads it again.

    A normal import that fails leaves nothing behind; one made by :func:`import_without_runtime`
    does, and a later ``import xbbg._core`` would take it from the cache without the search help.
    """
    if sys.modules.get(CORE_MODULE) is core:
        del sys.modules[CORE_MODULE]
    package = sys.modules.get(CORE_MODULE.rpartition(".")[0])
    if package is not None:
        if vars(package).get("_core") is core:
            del vars(package)["_core"]
        if vars(package).get("_core_module") is core:
            vars(package)["_core_module"] = None
