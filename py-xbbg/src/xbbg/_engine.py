"""Engine ownership and scoped routing.

Request, schema, and subscription modules look up the same engine here. Keeping
this state below the facade avoids lazy import cycles and gives offline callers
one engine-construction seam to replace.
"""

from __future__ import annotations

import asyncio
import atexit
import contextvars
import logging
import sys
import threading
from typing import Any
import warnings

from . import _core_guard
from ._sync import _stop_notebook_sync_loop

logger = logging.getLogger(__name__)


# Engine configuration (set before first use)
_config = None  # PyEngineConfig instance or None

# Lazy-load the engine to avoid import errors when the Rust module isn't built
_engine = None
_engine_lock = threading.Lock()

# Scoped engine for multi-engine routing (async-safe via contextvars)
_active_engine: contextvars.ContextVar[Engine | None] = contextvars.ContextVar("_active_engine", default=None)

# Number of active ``xbbg.testing.mock_engine`` contexts. Its middleware is
# process-global, so this is too: an Engine built while it is nonzero is offline.
_mock_engine_depth = 0
_mock_engine_lock = threading.Lock()

_OFFLINE_ENGINE_MESSAGE = (
    "This Engine was created while xbbg.testing.mock_engine was active, so it has no Bloomberg connection. "
    "Mocked requests resolve without one; anything that needs Bloomberg (a request no mock response matches "
    "in non-strict mode, subscriptions, worker_health(), subscription_feeds(), connections()) needs an Engine "
    "constructed outside mock_engine."
)


def _mock_engine_entered() -> None:
    global _mock_engine_depth
    with _mock_engine_lock:
        _mock_engine_depth += 1


def _mock_engine_exited() -> None:
    global _mock_engine_depth
    with _mock_engine_lock:
        _mock_engine_depth -= 1


def _mock_engine_active() -> bool:
    with _mock_engine_lock:
        return _mock_engine_depth > 0


def _native_engine_class() -> Any:
    """Return ``PyEngine``, first loading the Bloomberg runtime (``ImportError`` when none is found)."""
    from . import _core

    return _core.PyEngine


def _native_engine(engine: Engine) -> Any:
    """Return an Engine's native engine, or explain that it was built offline."""
    native = engine._py_engine
    if native is None:
        raise RuntimeError(_OFFLINE_ENGINE_MESSAGE)
    return native


class Engine:
    """Non-global Bloomberg engine for multi-source routing.

    Use as a context manager to scope all ``blp.*`` calls to this engine:

        engine = blp.Engine(host="localhost", auth_method="app", app_name="myapp")
        with engine:
            df = blp.bdp(...)  # uses this engine, not the global

    Or pass directly to individual calls:

        df = blp.bdp(..., engine=engine)

    The global ``configure()`` + ``blp.bdp()`` API is unaffected.

    ``bql_app_name`` sets the scoped default for BQL
    ``clientContext.appName`` without configuring authentication. A per-call
    ``bql(..., app_name=...)`` value overrides it.
    """

    def __init__(self, **kwargs: Any) -> None:
        from ._native import _core

        normalized = _normalize_config_kwargs(kwargs)
        config = _core.PyEngineConfig(**normalized)
        self._config_snapshot = config
        # An Engine built under mock_engine never connects: its mocked requests are
        # answered by middleware, and `_native_engine` explains what else it cannot do.
        self._py_engine = None if _mock_engine_active() else _native_engine_class().with_config(config)
        self._scope_tokens: contextvars.ContextVar[tuple[contextvars.Token, ...]] = contextvars.ContextVar(
            f"xbbg_engine_scope_tokens_{id(self)}",
            default=(),
        )

    def __enter__(self) -> Engine:
        token = _active_engine.set(self)
        self._scope_tokens.set((*self._scope_tokens.get(), token))
        return self

    def __exit__(self, *exc: Any) -> None:
        tokens = self._scope_tokens.get()
        if tokens:
            _active_engine.reset(tokens[-1])
            self._scope_tokens.set(tokens[:-1])

    async def __aenter__(self) -> Engine:
        return self.__enter__()

    async def __aexit__(self, *exc: Any) -> None:
        self.__exit__(*exc)

    def shutdown(self) -> None:
        if self._py_engine is not None:
            self._py_engine.signal_shutdown()

    def subscription_feeds(self) -> list[dict[str, Any]]:
        """Return shared-feed diagnostics for this engine, without identity data."""
        return _native_engine(self).subscription_feeds()

    def worker_health(self) -> list[tuple[int, str]]:
        """Return request-worker IDs and their current native health status."""
        return _native_engine(self).worker_health()

    def connections(self) -> list[dict[str, Any]]:
        """Return the servers each Bloomberg session is connected to, without credentials.

        One dict per session, request workers first and then subscription
        workers, with ``pool`` (``"request"`` or ``"subscription"``), ``worker``
        (the worker id within its pool) and ``servers`` (the ``host:port`` of
        every server whose connection is up, in the order they connected).
        ``servers`` is empty while the session has no connection.
        """
        return _native_engine(self).connections()


# =============================================================================
# Engine Lifecycle Management
# =============================================================================


def _atexit_cleanup() -> None:
    """Signal interpreter finalization, release the global engine, then wait for native teardown."""
    global _engine
    core = _core_guard.peek_core()
    if core is not None:
        try:
            core._signal_interpreter_shutdown()
        except Exception:
            logger.error("Failed to signal native interpreter shutdown", exc_info=True)

    with _engine_lock:
        engine = _engine
        _engine = None

    if engine is not None:
        try:
            engine.signal_shutdown()
        except Exception:
            logger.debug("Exception during atexit cleanup (ignored)", exc_info=True)
        # The last reference hands the native engine to a teardown thread.
        del engine

    try:
        _stop_notebook_sync_loop()
    except Exception:
        logger.debug("Exception stopping notebook sync bridge (ignored)", exc_info=True)

    if core is not None:
        try:
            core._wait_native_teardown()
        except Exception:
            logger.error("Failed to wait for native engine teardown", exc_info=True)


def _wait_native_teardown() -> None:
    """Wait until released engines have stopped their Bloomberg sessions.

    Dropping an engine's last reference hands it to a native teardown thread;
    waiting here keeps explicit shutdown synchronous without holding the GIL.
    Callers drop their own references first. In-flight async calls keep the
    engine alive until they finish, so the wait does not cover engines they hold.
    """
    core = sys.modules.get("xbbg._core")
    if core is not None:
        core._wait_native_teardown()


# Register cleanup handler
atexit.register(_atexit_cleanup)


def shutdown() -> None:
    """Shut down the Bloomberg engine.

    Signals all worker threads to stop and releases the engine. Once this call
    has released the last reference, it returns after the engine has stopped
    its Bloomberg sessions; that teardown runs on a native thread, so other
    Python threads keep running meanwhile.

    This is called automatically during Python interpreter shutdown.
    You usually don't need to call this directly.

    Example::

        import xbbg

        df = xbbg.bdp("AAPL US Equity", "PX_LAST")

        # Explicit shutdown (optional - happens automatically on exit)
        xbbg.shutdown()
    """
    global _engine
    with _engine_lock:
        engine = _engine
        _engine = None

    if engine is not None:
        engine.signal_shutdown()
        del engine
        _wait_native_teardown()


def reset() -> None:
    """Reset the engine to allow reconfiguration.

    Shuts down the current engine (if any) and clears configuration.
    The next Bloomberg request will create a fresh engine.

    Example::

        import xbbg

        # Initial usage
        df = xbbg.bdp("AAPL US Equity", "PX_LAST")

        # Need different config? Reset first
        xbbg.reset()
        xbbg.configure(port=9999)
        df = xbbg.bdp("AAPL US Equity", "PX_LAST")  # Uses new config
    """
    global _engine, _config
    with _engine_lock:
        engine = _engine
        _engine = None
        _config = None

    if engine is not None:
        engine.signal_shutdown()
        del engine
        _wait_native_teardown()


def is_connected() -> bool:
    """Check if Bloomberg is connected and healthy.

    Returns True if the engine exists and at least one worker has
    a live Bloomberg session. Returns False if the engine hasn't
    been created yet or all workers have lost their connection.

    Example::

        import xbbg

        print(xbbg.is_connected())  # False - not initialized yet

        df = xbbg.bdp("AAPL US Equity", "PX_LAST")

        print(xbbg.is_connected())  # True - connected
    """
    with _engine_lock:
        engine = _engine
    return engine is not None and engine.is_connected()


_VALID_CONFIG_KEYS: frozenset[str] = frozenset(
    {
        "host",
        "port",
        "servers",
        "zfp_remote",
        "request_pool_size",
        "subscription_pool_size",
        "runtime_worker_threads",
        "max_subscription_sessions",
        "shard_requests",
        "shard_threshold",
        "shard_chunk_size",
        "shard_max_concurrent",
        "validation_mode",
        "key_column",
        "subscription_flush_threshold",
        "max_event_queue_size",
        "command_queue_size",
        "subscription_stream_capacity",
        "overflow_policy",
        "warmup_services",
        "field_cache_path",
        "bql_app_name",
        "auth_method",
        "app_name",
        "dir_property",
        "user_id",
        "ip_address",
        "token",
        "tls_client_credentials",
        "tls_client_credentials_password",
        "tls_trust_material",
        "tls_handshake_timeout_ms",
        "tls_crl_fetch_timeout_ms",
        "num_start_attempts",
        "auto_restart_on_disconnection",
        "retry_max_retries",
        "retry_initial_delay_ms",
        "retry_backoff_factor",
        "retry_max_delay_ms",
        "request_timeout_ms",
        "streams_deactivated_warn_ms",
        "reconnect_grace_ms",
        "keep_alive_enabled",
        "keep_alive_inactivity_ms",
        "keep_alive_response_timeout_ms",
        "slow_consumer_hi_water_mark",
        "slow_consumer_lo_water_mark",
        "sdk_log_level",
        "socks5_host",
        "socks5_port",
    }
)


def _normalize_config_kwargs(kwargs: dict[str, Any]) -> dict[str, Any]:
    unknown = sorted(set(kwargs) - _VALID_CONFIG_KEYS)
    if unknown:
        raise TypeError(
            f"xbbg.configure() got unexpected keyword argument(s): {', '.join(unknown)}. "
            f"See EngineConfig() for available fields."
        )
    return dict(kwargs)


def configure(
    config=None,
    **kwargs,
) -> None:
    """Configure the xbbg engine before first use.

    This function must be called before any Bloomberg request is made.
    If called after the engine has started, the existing engine is shut
    down and will restart with the new config on next use.

    Can be called with an EngineConfig object, keyword arguments, or both
    (kwargs override config fields). All defaults come from Rust.

    See ``EngineConfig()`` for available fields and their defaults::

        >>> from xbbg import EngineConfig
        >>> EngineConfig()
        EngineConfig(host='localhost', port=8194, request_pool_size=2,
                     subscription_pool_size=1, ...)

    Args:
        config: An EngineConfig object with all settings.
        **kwargs: Override individual fields (host, port, request_pool_size,
            subscription_pool_size, runtime_worker_threads,
            max_subscription_sessions, shard_requests, shard_threshold,
            shard_chunk_size, shard_max_concurrent, field_cache_path,
            bql_app_name, auth_method, app_name, user_id, ip_address, token,
            etc.). ``bql_app_name`` is an optional BQL
            ``clientContext.appName`` default, independent of the
            authentication-only ``app_name``. Per-call BQL ``app_name`` values
            override it; when it is None and no per-call value is supplied, the
            request element is omitted. The closed string fields are
            ``validation_mode`` (``"disabled"`` (default), ``"lenient"``, or
            ``"strict"``), ``overflow_policy`` (``"drop_newest"`` (default) or
            ``"block"``), ``sdk_log_level`` (``"off"`` (default),
            ``"fatal"``, ``"error"``, ``"warn"``, ``"info"``, ``"debug"``, or
            ``"trace"``), and ``key_column``, the name of the result column
            holding each row's security: ``"ticker"`` (default, deprecated;
            the first result that uses it emits a ``FutureWarning``) or
            ``"security"``, which becomes the default in the next major release.
            ``tls_client_credentials`` and ``tls_trust_material`` accept file
            paths as ``str`` or in-memory DER material as ``bytes`` (PKCS#12
            credentials and PKCS#7 trust). Supply both, using the same
            representation; byte material is never written to temporary files.
            ``reconnect_grace_ms`` (default 10000) bounds how long a request
            session may have no connection to any server before its in-flight
            requests fail with a transient error; a single dropped connection
            fails nothing, because the SDK carries requests over another
            connection or finishes them after it reconnects. ``0`` fails them
            as soon as the last connection drops, and ``request_timeout_ms``
            still applies independently.

    Raises:
        TypeError: If an unknown keyword argument is passed.
        ValueError: If `num_start_attempts` is less than 1.
        RuntimeWarning: If called after the engine has already started
            (the existing engine is shut down and will restart with the new config).

    Example::

        import xbbg

        # Option 1: Using keyword arguments (most common)
        xbbg.configure(request_pool_size=4, subscription_pool_size=2)
        # Opt-in sharding for wide multi-security BDP/BDH requests
        xbbg.configure(
            request_pool_size=6,
            shard_requests=True,
            shard_threshold=20,
            shard_chunk_size=16,
            shard_max_concurrent=4,
        )


        # Option 2: Using EngineConfig object
        from xbbg import EngineConfig

        xbbg.configure(EngineConfig(request_pool_size=4))

        # Option 3: EngineConfig + overrides
        cfg = EngineConfig(request_pool_size=4)
        xbbg.configure(cfg, subscription_pool_size=2)

        # Option 4: Default BQL application context (not authentication)
        xbbg.configure(bql_app_name="example-bql-app")

        # Option 5: B-PIPE / SAPI authentication
        xbbg.configure(
            host="bpipe-host",
            port=8195,
            auth_method="manual",
            app_name="my-app",
            user_id="123456",
            ip_address="10.0.0.1",
            num_start_attempts=5,
            auto_restart_on_disconnection=False,
        )

        # Option 6: Custom field cache location
        xbbg.configure(field_cache_path="/data/bloomberg/field_cache.json")
    """
    global _config, _engine

    normalized = _normalize_config_kwargs(kwargs)

    if (num_start_attempts := normalized.get("num_start_attempts")) is not None and num_start_attempts < 1:
        raise ValueError("num_start_attempts must be at least 1")

    from ._native import _core

    configured = config if config is not None else _core.PyEngineConfig(**normalized)
    with _engine_lock:
        if config is not None:
            for key, value in normalized.items():
                setattr(configured, key, value)
        previous_engine = _engine
        _engine = None
        _config = configured

    if previous_engine is not None:
        warnings.warn(
            "xbbg.configure() called after engine was already started. "
            "The existing engine has been shut down and will restart with new config on next use. "
            "To avoid this, call configure() before any Bloomberg request, "
            "or use xbbg.Engine(...) for scoped configuration.",
            RuntimeWarning,
            stacklevel=2,
        )
        previous_engine.signal_shutdown()
        del previous_engine
        _wait_native_teardown()

    logger.info("Engine configured: %s", configured)


def _get_engine(*, engine: Engine | None = None):
    """Get the active engine: explicit arg > contextvar scope > global singleton."""
    if engine is not None:
        return _native_engine(engine)

    scoped = _active_engine.get()
    if scoped is not None:
        return _native_engine(scoped)

    global _engine
    if _engine is None:
        # Outside the lock: finding the Bloomberg runtime can include downloading it.
        _native_engine_class()
    with _engine_lock:
        if _engine is None:
            engine_class = _native_engine_class()
            if _config is not None:
                logger.debug("Creating PyEngine with config: %s", _config)
                _engine = engine_class.with_config(_config)
            else:
                logger.debug("Creating PyEngine with default config")
                _engine = engine_class()
            logger.info("PyEngine connected to Bloomberg")
        return _engine


async def _aget_engine(*, engine: Engine | None = None):
    """Async :func:`_get_engine`: start a missing global engine off the event loop.

    Starting the engine blocks while Bloomberg sessions connect (hundreds of
    milliseconds, longer while the SDK retries), which would otherwise stall
    every other task on the caller's loop during the first request.
    """
    if engine is not None or _active_engine.get() is not None or _engine is not None:
        return _get_engine(engine=engine)
    return await asyncio.to_thread(_get_engine)


_TICKER_KEY_COLUMN_WARNING = (
    "xbbg results name the security column 'ticker', which collides with Bloomberg's TICKER field. "
    "The next major release renames it 'security'; pass key_column='security' to xbbg.configure() "
    "or xbbg.Engine() to switch now."
)


def _active_key_column() -> str:
    """Key column of the engine this context routes requests to, without starting one."""
    scoped = _active_engine.get()
    if scoped is not None:
        return scoped._config_snapshot.key_column.lower()
    with _engine_lock:
        config = _config
    if config is not None:
        return config.key_column.lower()
    from ._services_gen import KEY_COLUMN_DEFAULT

    return KEY_COLUMN_DEFAULT


_ticker_key_column_warned = False


_ticker_warning_lock = threading.Lock()


def _warn_ticker_key_column(table: Any) -> None:
    """Emit at most one ``FutureWarning`` per process for a result keyed by ``ticker``.

    The warning counts as emitted only once ``warnings`` has issued it. Under a
    filter that turns ``FutureWarning`` into an error, every such result raises,
    so whether a call raises never depends on which call came first.
    """
    global _ticker_key_column_warned
    if _ticker_key_column_warned or _active_key_column() != "ticker" or "ticker" not in table.column_names:
        return
    from .exceptions import _warn_at_user_frame

    with _ticker_warning_lock:
        if _ticker_key_column_warned:
            return
        _warn_at_user_frame(_TICKER_KEY_COLUMN_WARNING, FutureWarning)
        _ticker_key_column_warned = True


def _normalize_engine_exception(exc: Exception) -> Exception:
    from ._native import _core
    from .exceptions import (
        BlpFieldError,
        BlpLimitError,
        BlpRequestError,
        BlpSecurityError,
        BlpSubscriptionDataLossError,
        BlpValidationError,
    )

    if isinstance(exc, _core.BlpSubscriptionDataLossError) and not isinstance(exc, BlpSubscriptionDataLossError):
        mapped = BlpSubscriptionDataLossError(
            str(exc),
            topic=getattr(exc, "topic", ""),
            detail=getattr(exc, "detail", ""),
        )
        mapped.bloomberg_request_id = getattr(exc, "bloomberg_request_id", None)
        mapped.bloomberg_request_ids = getattr(exc, "bloomberg_request_ids", [])
        return mapped

    if isinstance(exc, _core.BlpValidationError) and not isinstance(exc, BlpValidationError):
        mapped = BlpValidationError.from_rust_error(str(exc))
        mapped.bloomberg_request_id = getattr(exc, "bloomberg_request_id", None)
        mapped.bloomberg_request_ids = getattr(exc, "bloomberg_request_ids", [])
        return mapped

    for native_cls, public_cls in (
        (_core.BlpLimitError, BlpLimitError),
        (_core.BlpSecurityError, BlpSecurityError),
        (_core.BlpFieldError, BlpFieldError),
        (_core.BlpRequestError, BlpRequestError),
    ):
        if isinstance(exc, native_cls) and not isinstance(exc, public_cls):
            return public_cls(
                str(exc),
                service=getattr(exc, "service", None),
                operation=getattr(exc, "operation", None),
                request_id=getattr(exc, "request_id", None),
                code=getattr(exc, "code", None),
                bloomberg_request_id=getattr(exc, "bloomberg_request_id", None),
                bloomberg_request_ids=getattr(exc, "bloomberg_request_ids", None),
            )

    return exc
