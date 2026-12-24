"""Tests for offline xbbg.blp behavior.

These tests verify selected Python API behavior without requiring a Bloomberg connection.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import inspect
from pathlib import Path
import sys
import threading
from types import ModuleType
from typing import Any
from unittest import TestCase

import pytest

from xbbg import _endpoints, _engine, _sync, blp

_CASE = TestCase()


@pytest.mark.thread_unsafe(reason="the notebook sync bridge is one process-wide thread")
class TestNotebookSyncBridge:
    """Tests for sync wrappers called from running event loops."""

    def test_generic_async_context_still_raises(self, monkeypatch):
        """Non-notebook async callers should be directed to the async API."""

        async def fake_request():
            return "ok"

        wrapper = _sync._build_sync_wrapper("bdp", fake_request)
        monkeypatch.setattr(_sync, "_is_notebook_context", lambda: False)

        async def call_wrapper():
            wrapper()

        with pytest.raises(RuntimeError, match="await abdp"):
            asyncio.run(call_wrapper())

    def test_marimo_context_uses_notebook_bridge(self, monkeypatch):
        """Marimo callers should use the notebook bridge without requiring IPykernel."""

        marimo = ModuleType("marimo")
        vars(marimo)["running_in_notebook"] = lambda: True
        monkeypatch.setitem(sys.modules, "marimo", marimo)
        monkeypatch.setitem(sys.modules, "IPython", None)
        monkeypatch.setattr(
            _sync,
            "_run_in_notebook_sync_bridge",
            lambda async_func, args, kwargs: async_func.__name__,
        )

        async def call_bdp():
            return blp.bdp("AAPL US Equity", "PX_LAST")

        _CASE.assertEqual(asyncio.run(call_bdp()), "abdp")

    def test_imported_marimo_outside_notebook_still_raises(self, monkeypatch):
        """Importing marimo alone should not make a generic event loop a notebook."""

        marimo = ModuleType("marimo")
        vars(marimo)["running_in_notebook"] = lambda: False
        monkeypatch.setitem(sys.modules, "marimo", marimo)
        monkeypatch.setitem(sys.modules, "IPython", None)

        async def call_bdp():
            return blp.bdp("AAPL US Equity", "PX_LAST")

        with pytest.raises(RuntimeError, match="await abdp"):
            asyncio.run(call_bdp())

    def test_notebook_context_uses_background_loop_and_preserves_contextvars(self, monkeypatch):
        """Notebook callers should block on a background loop without losing context."""

        scoped_value = contextvars.ContextVar("scoped_value", default="missing")

        async def fake_request():
            return scoped_value.get(), threading.current_thread().name

        wrapper = _sync._build_sync_wrapper("bdp", fake_request)
        monkeypatch.setattr(_sync, "_is_notebook_context", lambda: True)
        token = scoped_value.set("active-engine")

        async def call_wrapper():
            return wrapper()

        try:
            value, thread_name = asyncio.run(call_wrapper())
        finally:
            scoped_value.reset(token)
            _sync._stop_notebook_sync_loop()

        _CASE.assertEqual(value, "active-engine")
        _CASE.assertNotEqual(thread_name, threading.current_thread().name)

    def test_notebook_context_propagates_async_exceptions(self, monkeypatch):
        """Async failures should surface unchanged to the sync caller."""

        class ExpectedError(Exception):
            pass

        async def fake_request():
            raise ExpectedError("boom")

        wrapper = _sync._build_sync_wrapper("bdh", fake_request)
        monkeypatch.setattr(_sync, "_is_notebook_context", lambda: True)

        async def call_wrapper():
            wrapper()

        try:
            with pytest.raises(ExpectedError, match="boom"):
                asyncio.run(call_wrapper())
        finally:
            _sync._stop_notebook_sync_loop()

    def test_notebook_context_propagates_base_exceptions_without_hanging(self):

        class BridgeAbort(BaseException):
            pass

        expected = BridgeAbort("abort")
        received: list[BaseException] = []

        async def fake_request():
            raise expected

        def call_bridge():
            try:
                _sync._run_in_notebook_sync_bridge(fake_request, (), {})
            except BaseException as error:
                received.append(error)

        caller = threading.Thread(target=call_bridge, daemon=True)
        caller.start()
        caller.join(timeout=1)
        try:
            assert not caller.is_alive()
            assert received == [expected]
        finally:
            _sync._stop_notebook_sync_loop()

    def test_stopping_notebook_bridge_cancels_active_call_and_releases_thread(self):

        started = threading.Event()
        received: list[BaseException] = []

        async def fake_request():
            started.set()
            await asyncio.Event().wait()

        def call_bridge():
            try:
                _sync._run_in_notebook_sync_bridge(fake_request, (), {})
            except BaseException as error:
                received.append(error)

        caller = threading.Thread(target=call_bridge, daemon=True)
        caller.start()
        assert started.wait(timeout=1)

        _sync._stop_notebook_sync_loop()
        caller.join(timeout=1)

        assert not caller.is_alive()
        assert len(received) == 1
        assert isinstance(received[0], concurrent.futures.CancelledError)
        assert not any(
            thread.name == "xbbg-notebook-sync-bridge" and thread.is_alive() for thread in threading.enumerate()
        )

    def test_stop_cancels_call_accepted_before_loop_dispatch(self, monkeypatch):

        async def get_loop():
            return asyncio.get_running_loop()

        loop = _sync._notebook_sync_bridge.submit(get_loop, (), {})
        loop_blocked = threading.Event()
        release_loop = threading.Event()
        call_accepted = threading.Event()
        received: list[BaseException] = []

        def block_loop():
            loop_blocked.set()
            release_loop.wait(timeout=1)

        loop.call_soon_threadsafe(block_loop)
        assert loop_blocked.wait(timeout=1)

        original_start = _sync._notebook_sync_bridge.start

        def mark_accepted(*args, **kwargs):
            call = original_start(*args, **kwargs)
            call_accepted.set()
            return call

        async def fake_request():
            return "too late"

        def call_bridge():
            try:
                _sync._run_in_notebook_sync_bridge(fake_request, (), {})
            except BaseException as error:
                received.append(error)

        monkeypatch.setattr(_sync._notebook_sync_bridge, "start", mark_accepted)
        caller = threading.Thread(target=call_bridge, daemon=True)
        caller.start()
        assert call_accepted.wait(timeout=1)

        stopper = threading.Thread(target=_sync._stop_notebook_sync_loop, daemon=True)
        stopper.start()
        try:
            caller.join(timeout=1)
            assert not caller.is_alive()
            assert len(received) == 1
            assert isinstance(received[0], concurrent.futures.CancelledError)
        finally:
            release_loop.set()
            stopper.join(timeout=1)
            assert not stopper.is_alive()

    def test_public_sync_wrappers_use_notebook_bridge(self, monkeypatch):
        """Generated and manual sync wrappers, including BQL (#353) and streams, bridge in notebooks."""

        def fake_bridge(async_func, args, kwargs):
            return async_func.__name__, args, kwargs

        monkeypatch.setattr(_sync, "_is_notebook_context", lambda: True)
        monkeypatch.setattr(_sync, "_run_in_notebook_sync_bridge", fake_bridge)

        query = "get(px_last) for(['AAPL US Equity'])"

        async def call_bql():
            return blp.bql(query, backend="pandas")

        async def call_subscribe():
            return blp.subscribe(["AAPL US Equity"], ["LAST_PRICE"])

        _CASE.assertEqual(asyncio.run(call_bql()), ("abql", (query,), {"backend": "pandas"}))
        _CASE.assertEqual(
            asyncio.run(call_subscribe()),
            ("asubscribe", (["AAPL US Equity"], ["LAST_PRICE"]), {}),
        )


class TestEngineContextScopes:
    """Scoped engines restore routing across nesting and concurrent tasks."""

    @staticmethod
    def _make_engine(monkeypatch):
        from xbbg import _core

        native_engine = object()

        class FakeConfig:
            def __init__(self, **kwargs):
                self.__dict__.update(kwargs)

        class FakePyEngine:
            @staticmethod
            def with_config(_config):
                return native_engine

        monkeypatch.setattr(_core, "PyEngineConfig", FakeConfig)
        monkeypatch.setattr(_core, "PyEngine", FakePyEngine)
        return blp.Engine(), native_engine

    def test_nested_same_engine_scope_restores_previous_routing(self, monkeypatch):
        engine, native_engine = self._make_engine(monkeypatch)
        previous: Any = object()
        previous_token = _engine._active_engine.set(previous)
        try:
            with engine:
                assert _engine._get_engine() is native_engine
                with engine:
                    assert _engine._get_engine() is native_engine
                assert _engine._get_engine() is native_engine
            assert _engine._active_engine.get() is previous
        finally:
            _engine._active_engine.reset(previous_token)

    def test_concurrent_same_engine_scopes_restore_each_task_context(self, monkeypatch):
        engine, native_engine = self._make_engine(monkeypatch)

        async def exercise_scopes():
            entered = 0
            both_entered = asyncio.Event()

            async def worker(previous):
                nonlocal entered
                previous_token = _engine._active_engine.set(previous)
                try:
                    async with engine:
                        entered += 1
                        if entered == 2:
                            both_entered.set()
                        await both_entered.wait()
                        assert _engine._get_engine() is native_engine
                    assert _engine._active_engine.get() is previous
                finally:
                    _engine._active_engine.reset(previous_token)

            await asyncio.gather(worker(object()), worker(object()))

        asyncio.run(exercise_scopes())


class TestExtSyncify:
    """Tests for xbbg.ext sync wrappers sharing the core async boundary."""

    def test_sync_context_runs_helper(self):
        from xbbg.ext._utils import _syncify

        async def afake_ext(value):
            return f"ok:{value}"

        wrapper = _syncify(afake_ext)

        _CASE.assertEqual(wrapper("value"), "ok:value")
        _CASE.assertEqual(getattr(wrapper, "__name__", None), "fake_ext")

    def test_generic_async_context_rejects_before_creating_coroutine(self):
        from xbbg.ext._utils import _syncify

        created = False

        def afake_ext():
            nonlocal created
            created = True

            async def inner():
                return "ok"

            return inner()

        wrapper = _syncify(afake_ext)

        async def call_wrapper():
            wrapper()

        with pytest.raises(RuntimeError, match="await afake_ext"):
            asyncio.run(call_wrapper())

        _CASE.assertFalse(created)

    def test_notebook_context_uses_core_bridge(self, monkeypatch):

        from xbbg.ext._utils import _syncify

        async def afake_ext(*args, **kwargs):
            return args, kwargs

        wrapper = _syncify(afake_ext)

        def fake_bridge(async_func, args, kwargs):
            return async_func.__name__, args, kwargs

        monkeypatch.setattr(_sync, "_is_notebook_context", lambda: True)
        monkeypatch.setattr(_sync, "_run_in_notebook_sync_bridge", fake_bridge)

        async def call_wrapper():
            return wrapper("abc", flag=True)

        name, args, kwargs = asyncio.run(call_wrapper())

        _CASE.assertEqual(name, "afake_ext")
        _CASE.assertEqual(args, ("abc",))
        _CASE.assertEqual(kwargs, {"flag": True})


class TestBdtick:
    """Tests for bdtick (tick data) function."""

    def test_bdtick_sync_signature_matches_async(self):
        """bdtick exposes the generated sync signature for IDE/runtime help."""
        import xbbg

        sync_sig = inspect.signature(blp.bdtick)
        async_sig = inspect.signature(blp.abdtick)

        _CASE.assertEqual(sync_sig, async_sig)
        _CASE.assertEqual(inspect.signature(xbbg.bdtick), async_sig)
        _CASE.assertIn("request_tz", sync_sig.parameters)
        _CASE.assertIn("output_tz", sync_sig.parameters)
        _CASE.assertIn("event_types", sync_sig.parameters)

    def test_top_level_stub_reexports_bdtick(self):
        """Generated top-level stub preserves IDE help for xbbg.bdtick."""
        import xbbg

        stub = Path(xbbg.__file__).with_name("__init__.pyi")
        text = stub.read_text()

        _CASE.assertIn("bdtick as bdtick", text)
        _CASE.assertIn('"bdtick"', text)
        _CASE.assertNotIn("__all__ = []", text)


_FIELD_TYPE_ENDPOINTS = pytest.mark.parametrize(
    ("endpoint", "default_type", "extra_args"),
    [
        ("abdp", "string", {}),
        ("abdh", "float64", {"start_date": "2024-01-01", "end_date": "2024-01-02"}),
    ],
)


class TestGeneratedEndpointFieldTypes:
    """Typed endpoints take field types from the engine that serves each request."""

    class FakeEngine:
        def __init__(self, label: str, answers: list[str] | None = None):
            self.label = label
            self.answers = list(answers or [])
            self.calls = []
            self.dispatched_types = []

        async def resolve_field_types(self, fields, overrides, resolved_default_type):
            self.calls.append((list(fields), overrides, resolved_default_type))
            arrow_type = self.answers.pop(0) if self.answers else f"{self.label}:{resolved_default_type}"
            return dict.fromkeys(fields, arrow_type)

        async def request(self, params):
            from xbbg._core import ArrowTable

            self.dispatched_types.append(params["field_types"])
            return ArrowTable.from_pylist([{"security": "IBM US Equity", "value": 1.0}]).to_batches()[0]

    @staticmethod
    def _call(endpoint, extra_args, field_types=None):
        call = getattr(blp, endpoint)("IBM US Equity", ["PX_LAST", "VOLUME"], field_types=field_types, **extra_args)
        return asyncio.run(call)

    @staticmethod
    def _route_engines(monkeypatch, active):
        monkeypatch.setattr(_engine, "_get_engine", lambda **_kwargs: active[0])

    @_FIELD_TYPE_ENDPOINTS
    def test_every_request_asks_the_active_engine(self, monkeypatch, endpoint, default_type, extra_args):
        fake_engine = self.FakeEngine("engine")
        self._route_engines(monkeypatch, [fake_engine])

        self._call(endpoint, extra_args)
        self._call(endpoint, extra_args)

        expected = dict.fromkeys(["PX_LAST", "VOLUME"], f"engine:{default_type}")
        _CASE.assertEqual(fake_engine.dispatched_types, [expected, expected])
        _CASE.assertEqual(fake_engine.calls, [(["PX_LAST", "VOLUME"], None, default_type)] * 2)

    @_FIELD_TYPE_ENDPOINTS
    def test_scoped_engines_each_supply_their_own_types(self, monkeypatch, endpoint, default_type, extra_args):
        engine_a = self.FakeEngine("a")
        engine_b = self.FakeEngine("b")
        active = [engine_a]
        self._route_engines(monkeypatch, active)

        self._call(endpoint, extra_args)
        active[0] = engine_b
        self._call(endpoint, extra_args)
        active[0] = engine_a
        self._call(endpoint, extra_args)

        _CASE.assertEqual([types["PX_LAST"] for types in engine_a.dispatched_types], [f"a:{default_type}"] * 2)
        _CASE.assertEqual([types["PX_LAST"] for types in engine_b.dispatched_types], [f"b:{default_type}"])

    @_FIELD_TYPE_ENDPOINTS
    def test_later_engine_answer_replaces_earlier_default(self, monkeypatch, endpoint, default_type, extra_args):
        # First lookup falls back to the default (e.g. apiflds unavailable); the
        # engine later learns the real type and the next request must use it.
        fake_engine = self.FakeEngine("engine", answers=[default_type, "int64"])
        self._route_engines(monkeypatch, [fake_engine])

        self._call(endpoint, extra_args)
        self._call(endpoint, extra_args)

        _CASE.assertEqual([types["VOLUME"] for types in fake_engine.dispatched_types], [default_type, "int64"])

    @_FIELD_TYPE_ENDPOINTS
    def test_per_call_overrides_apply_after_resolution(self, monkeypatch, endpoint, default_type, extra_args):
        fake_engine = self.FakeEngine("engine")
        self._route_engines(monkeypatch, [fake_engine])

        self._call(endpoint, extra_args, {"PX_LAST": "decimal128"})
        self._call(endpoint, extra_args)

        _CASE.assertEqual(
            fake_engine.dispatched_types,
            [
                {"PX_LAST": "decimal128", "VOLUME": f"engine:{default_type}"},
                dict.fromkeys(["PX_LAST", "VOLUME"], f"engine:{default_type}"),
            ],
        )
        _CASE.assertEqual(fake_engine.calls, [(["PX_LAST", "VOLUME"], None, default_type)] * 2)

    @_FIELD_TYPE_ENDPOINTS
    def test_mocked_request_never_needs_an_engine(self, monkeypatch, endpoint, default_type, extra_args):
        """A middleware that answers the request (xbbg.testing.mock_engine) works without Bloomberg."""
        from xbbg.testing import mock_engine

        def no_engine(**_kwargs):
            raise AssertionError("a mocked request must not start or query an engine")

        monkeypatch.setattr(_engine, "_get_engine", no_engine)
        with mock_engine([[{"security": "IBM US Equity", "field": "PX_LAST", "value": "1.0"}]]):
            result = self._call(endpoint, extra_args)

        _CASE.assertEqual(len(result), 1)


@pytest.mark.parametrize(
    ("async_name", "sync_name"),
    [(spec.async_name, spec.sync_name) for spec in _endpoints._GENERATED_ENDPOINT_SPECS.values()],
)
def test_sync_wrappers_preserve_original_async_functions(async_name, sync_name):
    async_func = getattr(blp, async_name)
    sync_func = getattr(blp, sync_name)

    assert async_func is getattr(_endpoints, async_name)
    assert inspect.iscoroutinefunction(async_func)
    assert Path(async_func.__code__.co_filename).name == "_endpoints.py"
    assert sync_func.__wrapped__ is async_func
    assert inspect.signature(sync_func) == inspect.signature(async_func)


def test_request_ids_stay_unique_when_the_clock_repeats(monkeypatch):
    # Windows advances time.time_ns() in coarse ticks, so back-to-back requests
    # can read the same value.
    monkeypatch.setattr(blp.time, "time_ns", lambda: 1_000)
    labels = [blp._next_request_id() for _ in range(3)]
    assert len(set(labels)) == 3
    numbers = [int(label.removeprefix("req-")) for label in labels]
    assert numbers == sorted(numbers)
