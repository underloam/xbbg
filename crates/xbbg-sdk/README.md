# xbbg-sdk

Locate and optionally provision the Bloomberg C++ SDK (`blpapi`) runtime shared by `xbbg` crates and bindings.

This crate never depends on `xbbg-blpapi-sys` (directly or transitively) and never links `blpapi`, so you can use it before any Bloomberg library exists on the machine.

## Quick start (resolver only — default features)

By default, `xbbg-sdk` builds only the resolver (`hex`, `serde`, `serde_json`, `sha2`) with zero networking dependencies. Pair it with `xbbg_core::load` (or `xbbg_async::load`) to locate and load the Bloomberg runtime using the same search order as the Python, Node, Java, and MCP packages:

```rust,no_run
use xbbg_sdk::Platform;
use xbbg_sdk::locate::{LocateRequest, locate};

fn load_bloomberg_runtime() -> Result<(), Box<dyn std::error::Error>> {
    let located = locate(&LocateRequest::default());
    for candidate in &located.candidates {
        if xbbg_core::load(&candidate.path).is_ok() {
            return Ok(());
        }
    }
    if let Some(platform) = Platform::current() {
        xbbg_core::load_system(platform.library_name())?;
        return Ok(());
    }
    Err("Bloomberg BLPAPI runtime not found".into())
}
```

## Features

| Feature | Description |
|---------|-------------|
| *(default)* | Resolver only: `Platform`, the shared search order (`locate`), cache root discovery, `provenance.json`, and SHA-256 verification of cached installs. Zero network dependencies. |
| `provision` | Opt-in downloader (`Provisioner`, `Source`, `blocking`, and the `xbbg-sdk` CLI binary) for installing `blpapi` into the shared xbbg cache from a PyPI index, conda channel, or archive. |

## Search order (`locate`)

1. Explicit path (`LocateRequest::explicit`)
2. `BLPAPI_LIB_DIR`
3. `BLPAPI_ROOT`
4. `XBBG_DEV_SDK_ROOT`
5. `<repo_root>/vendor/blpapi-sdk` (when `LocateRequest::repo_root` is set)
6. Host hints (`LocateRequest::hints`)
7. Bloomberg Terminal installations (`C:\blp\DAPI`, `~/blp/DAPI`, `/opt/bloomberg/DAPI`, etc.)
8. OS library search path (`PATH`, `LD_LIBRARY_PATH`, `DYLD_LIBRARY_PATH`, `DYLD_FALLBACK_LIBRARY_PATH`)
9. Verified installs in the shared xbbg cache (`XBBG_CACHE_DIR` or per-user cache directory)

The OS dynamic loader search (`xbbg_core::load_system`) is tried by callers between steps 8 and 9.
