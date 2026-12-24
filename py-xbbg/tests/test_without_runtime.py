"""xbbg on a machine without Bloomberg: only code that calls Bloomberg may need its runtime.

Every script runs in a new interpreter, because the one running the suite has loaded a runtime.
"""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import textwrap

import xbbg

# Every search for a Bloomberg runtime fails, whatever this machine has installed.
_NO_RUNTIME = """
    import sys

    import xbbg
    from xbbg import _sdk


    def no_runtime(core):
        raise ImportError("no Bloomberg runtime", name="xbbg._core")


    _sdk.load_runtime = no_runtime
"""


def _run(*parts: str) -> None:
    result = subprocess.run(
        [sys.executable, "-c", "".join(textwrap.dedent(part) for part in parts)],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": str(Path(xbbg.__file__).resolve().parents[1])},
        timeout=180,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_narwhals_plugin_does_not_load_the_native_extension():
    """Narwhals, and so scikit-learn, loads every registered plugin for objects it does not know."""
    _run(
        """
        from importlib.metadata import entry_points
        import sys

        import narwhals as nw

        sys.modules["xbbg._core"] = None  # importing the extension at all now raises ImportError

        (plugin,) = entry_points(group="narwhals.plugins", name="xbbg")
        assert plugin.load().is_native(object()) is False

        foreign = object()
        assert nw.from_native(foreign, pass_through=True) is foreign
        """
    )


def test_every_module_and_public_name_imports():
    _run(
        _NO_RUNTIME,
        """
        import importlib
        import pkgutil


        def error_of(load, *args):
            try:
                load(*args)
            except Exception as exc:
                return repr(exc)
            return None


        modules = {module.name for module in pkgutil.walk_packages(xbbg.__path__, "xbbg.")} - {"xbbg._core"}
        assert {"xbbg.blp", "xbbg.testing", "xbbg.ext.futures", "xbbg.markets.info"} <= modules
        failures = {name: error for name in sorted(modules) if (error := error_of(importlib.import_module, name))}
        assert not failures, failures

        # These two are, or call into, the part that needs Bloomberg.
        assert {name for name in xbbg.__all__ if error_of(getattr, xbbg, name)} == {"_core", "enable_sdk_logging"}
        assert "xbbg._core" not in sys.modules
        """,
    )


def test_classes_imported_first_are_the_ones_the_engine_uses():
    """``except`` and ``isinstance`` checks written before a runtime loads must match native objects."""
    _run(
        _NO_RUNTIME,
        """
        from xbbg import ArrowTable, BlpError, BlpRequestError, BlpValidationError

        _sdk.load_runtime = lambda core: None  # a runtime becomes available
        from xbbg import _core

        assert ArrowTable is _core.ArrowTable
        assert BlpError is _core.BlpError
        assert issubclass(BlpRequestError, _core.BlpRequestError)
        assert issubclass(BlpValidationError, _core.BlpValidationError)
        """,
    )


def test_mocked_requests_and_local_helpers_run_and_live_requests_say_what_is_missing():
    _run(
        _NO_RUNTIME,
        """
        from xbbg import blp, ext, markets
        from xbbg.testing import create_mock_response, mock_engine

        reference = create_mock_response(
            service="//blp/refdata",
            operation="ReferenceDataRequest",
            data={"TEST Equity": {"PX_LAST": 1.5}},
            request_id="sdk-request-1",
        )
        history = create_mock_response(
            service="//blp/refdata",
            operation="HistoricalDataRequest",
            data={"TEST Equity": {"2024-01-02": {"PX_LAST": 1}, "2024-01-03": {"PX_LAST": 2}}},
        )
        xbbg.configure(host="localhost")
        xbbg.enable_python_logging()
        with mock_engine([reference, history]), blp.Engine(host="localhost"):
            result = blp.bdp("TEST Equity", "PX_LAST", backend="native")
            newest_first = blp.bdh("TEST Equity", "PX_LAST", "2024-01-02", "2024-01-03", Sort="D", backend="native")
            try:
                blp.bdp("TEST Equity", "PX_LAST")
            except LookupError as exc:
                assert "No mock response matched" in str(exc)
            else:
                raise SystemExit("an unmatched request was answered")
        xbbg.disable_python_logging()
        assert result.to_pylist() == [{"ticker": "TEST Equity", "field": "PX_LAST", "value": "1.5"}]
        assert result.bloomberg_request_id == "sdk-request-1"
        assert [row["value"] for row in newest_first.to_pylist()] == ["2", "1"]

        assert ext.imbalance_side("not a code") is None
        assert markets.get_session_windows("TEST", mic="XNYS", regular_hours=("09:30", "16:00")).day == ("09:30", "16:00")

        for live in (lambda: blp.bdp("TEST Equity", "PX_LAST"), blp.Engine):
            try:
                live()
            except ImportError as exc:
                assert str(exc) == "no Bloomberg runtime"
            else:
                raise SystemExit("live code ran without a Bloomberg runtime")
        """,
    )
