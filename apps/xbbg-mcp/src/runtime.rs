//! Finds and loads the Bloomberg runtime in the background, while the server already answers.
//!
//! Only the engine needs the runtime: the handshake, the tool list and the argument checks work on
//! a machine without Bloomberg. [`RuntimeLoader`] starts loading when the server starts, and a tool
//! call waits for it before it touches the engine.
//!
//! The search order lives in `xbbg_host::sdk` (explicit path, `BLPAPI_LIB_DIR`, `BLPAPI_ROOT`,
//! `XBBG_DEV_SDK_ROOT`, the vendored SDK, hint directories, the Bloomberg Terminal, the operating
//! system's library search path variables, the operating system's own library search, then the
//! xbbg cache). The binary passes only what the launcher knows and the library cannot:
//!
//! | variable | meaning |
//! |---|---|
//! | `XBBG_MCP_LIB_DIR` | explicit runtime directory (or library file); searched first |
//! | `XBBG_MCP_HINT_DIRS` | directories to try after the vendored SDK, as an OS path list (`:` on Unix, `;` on Windows); the launcher passes the Python `blpapi` package directory |
//! | `XBBG_MCP_REPO_ROOT` | a development checkout; enables `<repo>/vendor/blpapi-sdk` and anchors a relative `XBBG_DEV_SDK_ROOT` |

use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use tokio::sync::watch;
use xbbg_host::sdk::provision::{ProvisionFallback, SdkLoadFailure, locate_and_load_or_provision};
use xbbg_host::sdk::{Hint, LocateRequest, SdkNotFound};

use crate::stdin::diagnostic;

pub(crate) const LIB_DIR_VAR: &str = "XBBG_MCP_LIB_DIR";
pub(crate) const HINT_DIRS_VAR: &str = "XBBG_MCP_HINT_DIRS";
pub(crate) const REPO_ROOT_VAR: &str = "XBBG_MCP_REPO_ROOT";

/// What a running server notices by itself, and what it cannot: its environment is fixed, and the
/// launcher looks for the `blpapi` package only once.
const RETRY_ADVICE: &str = "xbbg-mcp: the next tool call tries again; restart the server after \
                            changing its environment or installing blpapi";

/// Why no runtime loaded. stderr and the tool calls that needed the runtime get the same text.
#[derive(Debug)]
pub(crate) struct LoadError {
    /// Every refused location, or what went wrong while provisioning.
    pub(crate) reason: String,
    /// What to do about it.
    pub(crate) advice: String,
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}\n{}", self.reason, self.advice)
    }
}

type Load = Arc<dyn Fn() -> Result<(), LoadError> + Send + Sync>;

/// The outcome of one attempt; `None` while it runs.
type Attempt = watch::Receiver<Option<Result<(), Arc<LoadError>>>>;

/// Loads the runtime in the background, one attempt at a time.
///
/// The first attempt starts with the loader. [`Self::loaded`] joins the attempt in progress, so
/// concurrent calls share one outcome; a call that finds the last attempt failed starts the next
/// one, so a runtime supplied since then is used without a restart.
///
/// Every attempt has a thread of its own. Opening a library blocks and a download can take minutes:
/// that must not stall a Tokio worker, and the exit would wait for one of Tokio's blocking threads.
/// Exiting during a download is safe, because a runtime enters the xbbg cache by a rename.
pub(crate) struct RuntimeLoader {
    load: Load,
    attempt: Mutex<Attempt>,
}

impl RuntimeLoader {
    /// Starts the first attempt.
    pub(crate) fn start(load: impl Fn() -> Result<(), LoadError> + Send + Sync + 'static) -> Self {
        let load: Load = Arc::new(load);
        Self {
            attempt: Mutex::new(begin(&load)),
            load,
        }
    }

    /// Waits until the runtime is loaded, or says why it could not be.
    pub(crate) async fn loaded(&self) -> Result<(), Arc<LoadError>> {
        let mut attempt = self.current();
        match attempt.wait_for(Option::is_some).await.as_deref() {
            Ok(Some(outcome)) => outcome.clone(),
            // The thread panicked, or never started.
            _ => Err(Arc::new(LoadError {
                reason: "xbbg-mcp: loading the Bloomberg runtime stopped without a result".into(),
                advice: RETRY_ADVICE.into(),
            })),
        }
    }

    /// The attempt that is running or succeeded, else a new one.
    fn current(&self) -> Attempt {
        let mut attempt = self.attempt.lock().unwrap_or_else(PoisonError::into_inner);
        // Checked before the outcome is read: a thread that has ended publishes nothing more.
        let ended = attempt.has_changed().is_err();
        let failed = match &*attempt.borrow() {
            Some(outcome) => outcome.is_err(),
            None => ended,
        };
        if failed {
            *attempt = begin(&self.load);
        }
        attempt.clone()
    }
}

/// Starts an attempt on its own thread. The outcome is published after `load` has returned, so the
/// next attempt cannot overlap this one.
fn begin(load: &Load) -> Attempt {
    let (outcome, attempt) = watch::channel(None);
    let load = Arc::clone(load);
    let started = thread::Builder::new()
        .name("xbbg-mcp-load".into())
        .spawn(move || outcome.send_replace(Some(load().map_err(Arc::new))));
    if let Err(error) = started {
        diagnostic(format_args!(
            "xbbg-mcp: cannot start the thread that loads the Bloomberg runtime: {error}"
        ));
    }
    attempt
}

/// Returns whether `value` is an unfilled MCPB `${user_config.<key>}` placeholder.
///
/// MCPB hosts pass optional `user_config` entries unexpanded when the user leaves the
/// field blank in the bundle configuration UI.
pub(crate) fn is_unfilled_user_config_placeholder(value: &str) -> bool {
    let trimmed = value.trim();
    let Some(rest) = trimmed.strip_prefix("${user_config.") else {
        return false;
    };
    let Some(key) = rest.strip_suffix('}') else {
        return false;
    };
    !key.is_empty() && !key.contains('}')
}

fn non_empty_value(value: OsString) -> Option<OsString> {
    if value.is_empty() {
        return None;
    }
    if let Some(text) = value.to_str() {
        let trimmed = text.trim();
        if trimmed.is_empty() || is_unfilled_user_config_placeholder(trimmed) {
            return None;
        }
    }
    Some(value)
}

/// Builds the locate request from the launcher's variables; an empty variable or an
/// unfilled MCPB `${user_config.*}` placeholder counts as unset.
pub(crate) fn locate_request(get: impl Fn(&str) -> Option<OsString>) -> LocateRequest {
    let get = |name: &str| get(name).and_then(non_empty_value);
    LocateRequest {
        explicit: get(LIB_DIR_VAR).map(PathBuf::from),
        hints: get(HINT_DIRS_VAR)
            .map(|list| {
                std::env::split_paths(&list)
                    .filter(|dir| !dir.as_os_str().is_empty())
                    .map(|dir| Hint {
                        label: HINT_DIRS_VAR.to_owned(),
                        dir,
                        optional: false,
                    })
                    .collect()
            })
            .unwrap_or_default(),
        repo_root: get(REPO_ROOT_VAR).map(PathBuf::from),
        ..LocateRequest::default()
    }
}

/// Finds and loads the runtime for this process, provisioning into the shared xbbg cache
/// when `XBBG_SDK_SOURCE` is set and no explicit `XBBG_MCP_LIB_DIR` was given, and reports the
/// outcome on stderr.
pub(crate) fn load() -> Result<(), LoadError> {
    let request = locate_request(|name| std::env::var_os(name));
    let error = match locate_and_load_or_provision(&request, &ProvisionFallback::default()) {
        Ok(sdk) => {
            xbbg_log::info!(
                path = %sdk.path.display(),
                source = %sdk.source,
                detail = %sdk.detail,
                version = %sdk.version,
                "loaded the Bloomberg runtime"
            );
            return Ok(());
        }
        Err(SdkLoadFailure::NotFound(error)) => not_found(&error, request.explicit.is_some()),
        Err(SdkLoadFailure::Provision { code, message, .. }) => LoadError {
            reason: format!(
                "xbbg-mcp: failed to provision the Bloomberg runtime [{code}]: {message}"
            ),
            advice: RETRY_ADVICE.into(),
        },
    };
    diagnostic(format_args!("{error}"));
    Err(error)
}

/// A search that found nothing: every refusal, then how to supply a runtime. `explicit` says that
/// [`LIB_DIR_VAR`] named the runtime, in which case nothing else was searched.
fn not_found(error: &SdkNotFound, explicit: bool) -> LoadError {
    let advice = if explicit {
        format!(
            "xbbg-mcp: {LIB_DIR_VAR} names the runtime to use, so nothing else was tried; correct \
             it, or unset it to search BLPAPI_LIB_DIR, BLPAPI_ROOT, the Python blpapi package, a \
             Bloomberg Terminal (DAPI) install and the system's library directories\n{RETRY_ADVICE}"
        )
    } else {
        format!(
            "xbbg-mcp: set {LIB_DIR_VAR}, BLPAPI_LIB_DIR, BLPAPI_ROOT or XBBG_SDK_SOURCE (or run \
             `xbbg-mcp sdk --source <spec>`), install Bloomberg's blpapi package for the Python \
             the launcher finds, or use a Bloomberg Terminal (DAPI) install\n{RETRY_ADVICE}"
        )
    };
    LoadError {
        reason: format!("xbbg-mcp: {error}"),
        advice,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    fn request(vars: &[(&str, OsString)]) -> LocateRequest {
        let vars: HashMap<String, OsString> = vars
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect();
        locate_request(|name| vars.get(name).cloned())
    }

    #[test]
    fn nothing_set_searches_everything_with_the_process_environment() {
        assert_eq!(request(&[]), LocateRequest::default());
        assert_eq!(
            request(&[
                (LIB_DIR_VAR, OsString::new()),
                (HINT_DIRS_VAR, OsString::new()),
                (REPO_ROOT_VAR, OsString::new()),
            ]),
            LocateRequest::default()
        );
        assert_eq!(
            request(&[
                (LIB_DIR_VAR, "${user_config.blpapi_lib_dir}".into()),
                (HINT_DIRS_VAR, "  ".into()),
                (REPO_ROOT_VAR, " ${user_config.repo_root} ".into()),
            ]),
            LocateRequest::default()
        );
    }

    #[test]
    fn placeholder_detection_only_skips_unfilled_user_config_tokens() {
        assert!(is_unfilled_user_config_placeholder(
            "${user_config.blpapi_lib_dir}"
        ));
        assert!(is_unfilled_user_config_placeholder(
            "  ${user_config.host}  "
        ));
        assert!(!is_unfilled_user_config_placeholder("${user_config.}"));
        assert!(!is_unfilled_user_config_placeholder(
            "${user_config.a}/${user_config.b}"
        ));
        assert!(!is_unfilled_user_config_placeholder(
            "/opt/${user_config.blpapi_lib_dir}/lib"
        ));
        assert!(!is_unfilled_user_config_placeholder("/opt/blpapi/lib"));
    }

    #[test]
    fn a_failed_search_lists_the_refusals_and_the_ways_to_supply_a_runtime() {
        let error = SdkNotFound {
            rejected: Vec::new(),
        };
        let text = not_found(&error, false).to_string();
        assert!(
            text.starts_with("xbbg-mcp: no Bloomberg runtime library"),
            "{text}"
        );
        assert!(
            text.contains(LIB_DIR_VAR) && text.contains("BLPAPI_ROOT"),
            "{text}"
        );
        // An explicit directory is authoritative: the text must not suggest the rest was searched.
        let explicit = not_found(&error, true).to_string();
        assert!(
            explicit.contains("nothing else was tried") && explicit.contains(LIB_DIR_VAR),
            "{explicit}"
        );
        // Both end by saying what the next call retries and what needs a restart.
        assert!(text.ends_with(RETRY_ADVICE), "{text}");
        assert!(explicit.ends_with(RETRY_ADVICE), "{explicit}");
    }

    fn failure(attempt: usize) -> LoadError {
        LoadError {
            reason: format!("attempt {attempt}"),
            advice: String::new(),
        }
    }

    /// Lets a test end the first attempt: `wait` returns once the sender is dropped. An attempt
    /// left to itself can fail before the first call, which then starts the next one.
    fn gate() -> (mpsc::Sender<()>, impl Fn() + Send + Sync) {
        let (finish, finished) = mpsc::channel();
        let finished = Mutex::new(finished);
        let wait = move || {
            let _ = finished.lock().unwrap().recv();
        };
        (finish, wait)
    }

    #[tokio::test]
    async fn calls_made_during_an_attempt_share_its_outcome() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let (finish, wait) = gate();
        let loader = RuntimeLoader::start({
            let attempts = Arc::clone(&attempts);
            move || {
                wait();
                Err(failure(attempts.fetch_add(1, Ordering::SeqCst)))
            }
        });

        // Polled in order, so every call is waiting before the attempt may end.
        let (first, second, third, ()) = tokio::join!(
            biased;
            loader.loaded(),
            loader.loaded(),
            loader.loaded(),
            async move { drop(finish) }
        );

        for outcome in [first, second, third] {
            assert_eq!(outcome.unwrap_err().reason, "attempt 0");
        }
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_call_after_a_failure_tries_again_until_the_runtime_is_loaded() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let (finish, wait) = gate();
        let loader = RuntimeLoader::start({
            let attempts = Arc::clone(&attempts);
            move || {
                wait();
                match attempts.fetch_add(1, Ordering::SeqCst) {
                    attempt @ 0..=1 => Err(failure(attempt)),
                    _ => Ok(()),
                }
            }
        });

        let (first, ()) = tokio::join!(biased; loader.loaded(), async move { drop(finish) });
        assert_eq!(first.unwrap_err().reason, "attempt 0");
        assert_eq!(loader.loaded().await.unwrap_err().reason, "attempt 1");
        loader.loaded().await.unwrap();
        loader.loaded().await.unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn attempts_never_overlap() {
        let running = Arc::new(AtomicUsize::new(0));
        let overlaps = Arc::new(AtomicUsize::new(0));
        let loader = Arc::new(RuntimeLoader::start({
            let (running, overlaps) = (Arc::clone(&running), Arc::clone(&overlaps));
            move || {
                overlaps.fetch_add(running.fetch_add(1, Ordering::SeqCst), Ordering::SeqCst);
                thread::sleep(Duration::from_millis(1));
                running.fetch_sub(1, Ordering::SeqCst);
                Err(failure(0))
            }
        }));

        let callers: Vec<_> = (0..16)
            .map(|_| {
                let loader = Arc::clone(&loader);
                tokio::spawn(async move {
                    for _ in 0..20 {
                        loader.loaded().await.unwrap_err();
                    }
                })
            })
            .collect();
        for caller in callers {
            caller.await.unwrap();
        }

        assert_eq!(overlaps.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_attempt_that_panics_fails_its_calls_and_is_followed_by_another() {
        let attempts = AtomicUsize::new(0);
        let (finish, wait) = gate();
        let loader = RuntimeLoader::start(move || {
            wait();
            assert_ne!(attempts.fetch_add(1, Ordering::SeqCst), 0, "synthetic");
            Ok(())
        });

        let (first, ()) = tokio::join!(biased; loader.loaded(), async move { drop(finish) });
        let error = first.unwrap_err();
        assert!(error.reason.contains("without a result"), "{error}");
        loader.loaded().await.unwrap();
    }

    #[test]
    fn the_launcher_variables_become_the_request() {
        let hint_list = std::env::join_paths(["wheel", "other"]).unwrap();
        let request = request(&[
            (LIB_DIR_VAR, "explicit".into()),
            (HINT_DIRS_VAR, hint_list),
            (REPO_ROOT_VAR, "checkout".into()),
        ]);
        assert_eq!(request.explicit, Some(PathBuf::from("explicit")));
        assert_eq!(request.repo_root, Some(PathBuf::from("checkout")));
        let hints: Vec<_> = request
            .hints
            .iter()
            .map(|hint| (hint.label.as_str(), hint.dir.clone()))
            .collect();
        assert_eq!(
            hints,
            [
                (HINT_DIRS_VAR, PathBuf::from("wheel")),
                (HINT_DIRS_VAR, PathBuf::from("other"))
            ]
        );
        assert!(request.env.is_none() && request.cache_root.is_none());
    }
}
