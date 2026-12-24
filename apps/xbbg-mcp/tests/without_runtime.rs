//! The server without a Bloomberg runtime, driven over stdio as an MCP host does.
//!
//! `XBBG_MCP_LIB_DIR` names the only place to look, so an empty directory there means that no
//! runtime loads, whatever the machine has installed. Where a test needs one after all, it builds
//! a synthetic library.

use std::env::consts::{DLL_PREFIX, DLL_SUFFIX};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::LazyLock;
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

/// How long to wait for something that takes a moment on a working server.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The exit waits up to 5 s for answers still being written and 10 s each for the async runtime
/// and the engine. A server with none of these ends at once.
const PROMPT: Duration = Duration::from_secs(4);

/// The runtime's file name.
const LIBRARY: &str = if cfg!(windows) {
    "blpapi3_64.dll"
} else {
    "libblpapi3_64.so"
};

/// An empty directory of this test's own, spelled as the server reports it.
fn empty_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let dir = std::path::absolute(dir).expect("an absolute path");
    if dir.exists() {
        fs::remove_dir_all(&dir).expect("remove the last run's directory");
    }
    fs::create_dir_all(&dir).expect("create a directory");
    dir
}

/// Starts the program it is given as Node and Bun start theirs on Windows: next to the standard
/// handles it passes on its open files, in a list for C runtimes.
#[cfg(windows)]
const HOST: &str = r#"
use std::os::windows::ffi::OsStrExt;

unsafe extern "C" {
    fn _wspawnv(mode: i32, program: *const u16, arguments: *const *const u16) -> isize;
}

fn main() {
    const WAIT: i32 = 0;
    let program = std::env::args_os().nth(1).unwrap();
    let program: Vec<u16> = program.encode_wide().chain([0]).collect();
    let arguments = [program.as_ptr(), std::ptr::null()];
    let status = unsafe { _wspawnv(WAIT, program.as_ptr(), arguments.as_ptr()) };
    std::process::exit(status as i32);
}
"#;

/// The start of the synthetic library's source: how it prints.
const PRINT: &str = r#"#![allow(warnings)]
use std::ffi::{c_char, c_int, c_void};

unsafe extern "C" {
    fn puts(text: *const c_char) -> c_int;
    fn fflush(stream: *mut c_void) -> c_int;
}

fn print() {
    unsafe {
        puts(c"synthetic SDK output".as_ptr());
        fflush(std::ptr::null_mut());
    }
}
"#;

static SYNTHETIC_RUNTIME: LazyLock<PathBuf> = LazyLock::new(synthetic_runtime);

/// Builds a library with every function the server looks up. Like the real one it prints to
/// stdout through a C runtime, on Windows one of its own; it creates no session.
fn synthetic_runtime() -> PathBuf {
    let dir = empty_dir("synthetic-runtime");
    let mut source = PRINT.to_owned();
    let functions = include_str!("../../../crates/blpapi-sys/functions.txt");
    for name in functions.lines().map(str::trim) {
        if name.is_empty() || name.starts_with('#') {
            continue;
        }
        let body = match name {
            "blpapi_getVersionInfo" => {
                "(major: &mut i32, _: &mut i32, _: &mut i32, _: &mut i32) { *major = 3; }"
            }
            "blpapi_SessionOptions_create" => "() -> usize { print(); 0 }",
            _ => "() -> usize { 0 }",
        };
        source += &format!("#[unsafe(no_mangle)] pub extern \"C\" fn {name}{body}\n");
    }
    fs::create_dir(dir.join("src")).expect("create a directory");
    fs::write(dir.join("src/lib.rs"), source).expect("write the source");
    fs::write(
        dir.join("Cargo.toml"),
        "[package]\nname = \"synthetic\"\nedition = \"2024\"\n\n\
         [lib]\ncrate-type = [\"cdylib\"]\n\n[workspace]\n",
    )
    .expect("write the manifest");
    let mut build = Command::new(env!("CARGO"));
    #[cfg(windows)]
    {
        fs::create_dir(dir.join("src/bin")).expect("create a directory");
        fs::write(dir.join("src/bin/host.rs"), HOST).expect("write the host's source");
        build.env("RUSTFLAGS", "-Ctarget-feature=+crt-static");
    }
    let build = build
        .args(["build", "--offline", "--target-dir", "target"])
        .current_dir(&dir)
        .output()
        .expect("run cargo");
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    dir.join("target/debug")
        .join(format!("{DLL_PREFIX}synthetic{DLL_SUFFIX}"))
}

/// The server, started without any setting this process inherited.
fn command() -> Command {
    isolated(Command::new(env!("CARGO_BIN_EXE_xbbg-mcp")))
}

fn isolated(mut command: Command) -> Command {
    for (name, _) in std::env::vars_os() {
        let text = name.to_string_lossy();
        if ["XBBG_", "BLPAPI_", "RUST_LOG"]
            .iter()
            .any(|prefix| text.starts_with(prefix))
        {
            command.env_remove(&name);
        }
    }
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn lines(stream: impl Read + Send + 'static) -> Receiver<String> {
    let (line, lines) = mpsc::channel();
    thread::spawn(move || {
        BufReader::new(stream)
            .lines()
            .map_while(Result::ok)
            .try_for_each(|text| line.send(text))
    });
    lines
}

/// A client's end of a running server.
struct Session {
    server: Child,
    stdin: Option<ChildStdin>,
    stdout: Receiver<String>,
    stderr: Receiver<String>,
    log: String,
    requests: u64,
}

impl Session {
    fn start(command: &mut Command) -> Self {
        let mut server = command.spawn().expect("start xbbg-mcp");
        Self {
            stdin: server.stdin.take(),
            stdout: lines(server.stdout.take().expect("a piped stdout")),
            stderr: lines(server.stderr.take().expect("a piped stderr")),
            log: String::new(),
            requests: 0,
            server,
        }
    }

    /// What the server has written to stderr so far.
    fn log(&mut self) -> &str {
        for line in self.stderr.try_iter() {
            self.log.push_str(&line);
            self.log.push('\n');
        }
        &self.log
    }

    fn send(&mut self, message: &Value) {
        let stdin = self.stdin.as_mut().expect("stdin is open");
        writeln!(stdin, "{message}").expect("write to the server");
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.requests += 1;
        let id = self.requests;
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        let Ok(line) = self.stdout.recv_timeout(TIMEOUT) else {
            panic!("{method} got no answer; stderr:\n{}", self.log());
        };
        let answer: Value = serde_json::from_str(&line).expect("stdout carries only messages");
        assert_eq!(answer["id"], id, "{answer}");
        answer
    }

    /// Initializes the session and returns the names of the server's tools.
    fn handshake(&mut self) -> Vec<String> {
        let answer = self.request(
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "0"},
            }),
        );
        assert_eq!(answer["result"]["serverInfo"]["name"], "xbbg-mcp");
        self.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
        let answer = self.request("tools/list", json!({}));
        answer["result"]["tools"]
            .as_array()
            .expect("a tool list")
            .iter()
            .map(|tool| tool["name"].as_str().expect("a tool name").to_owned())
            .collect()
    }

    /// The error of a valid tool call, which needs the runtime.
    fn failed_call(&mut self, tool: &str, arguments: Value) -> String {
        let answer = self.request("tools/call", json!({"name": tool, "arguments": arguments}));
        assert_eq!(answer["error"]["code"], -32603, "{tool}: {answer}");
        answer["error"]["message"]
            .as_str()
            .expect("an error message")
            .to_owned()
    }

    /// Closes stdin and checks that the server ends promptly, with status 0 and nothing more to
    /// say on stdout. Returns its log.
    fn close(mut self) -> String {
        drop(self.stdin.take());
        let closed = Instant::now();
        while self.server.try_wait().expect("wait for exit").is_none() {
            assert!(
                closed.elapsed() < PROMPT,
                "still running; stderr:\n{}",
                self.log()
            );
            thread::sleep(Duration::from_millis(10));
        }
        let status = self.server.wait().expect("the exit status");
        assert_eq!(self.stdout.iter().next(), None, "stdout after the exit");
        self.log.extend(self.stderr.iter().map(|line| line + "\n"));
        assert!(status.success(), "{status}; stderr:\n{}", self.log);
        std::mem::take(&mut self.log)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // Only a failed test leaves the server running.
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

#[test]
fn a_client_can_list_the_tools_and_each_reports_the_missing_runtime() {
    let dir = empty_dir("tools");
    let mut session = Session::start(command().env("XBBG_MCP_LIB_DIR", &dir));
    let mut listed = session.handshake();
    assert!(!listed.is_empty());

    let securities = json!(["IBM US Equity"]);
    for (tool, arguments) in [
        ("bdp", json!({"tickers": securities, "fields": ["PX_LAST"]})),
        (
            "bdh",
            json!({
                "tickers": securities,
                "fields": ["PX_LAST"],
                "start_date": "2025-03-03",
                "end_date": "2025-03-07",
            }),
        ),
        ("bds", json!({"tickers": securities, "field": "DVD_HIST"})),
        (
            "bdib",
            json!({
                "ticker": "IBM US Equity",
                "start_datetime": "2025-03-03T14:30:00",
                "end_datetime": "2025-03-03T15:00:00",
                "interval": 5,
            }),
        ),
        (
            "bql",
            json!({"expression": "get(name()) for('IBM US Equity')"}),
        ),
        ("bsrch", json!({"domain": "FI:SYNTHETIC"})),
        ("bflds", json!({"fields": ["PX_LAST"]})),
        ("resolve_venues", json!({"securities": securities})),
        ("auction_snapshot", json!({"securities": securities})),
        ("check_entitlements", json!({"eids": [101]})),
        ("delay_status", json!({"tickers": securities})),
        (
            "request",
            json!({
                "service": "//blp/refdata",
                "operation": "ReferenceDataRequest",
                "securities": securities,
                "fields": ["PX_LAST"],
            }),
        ),
    ] {
        let error = session.failed_call(tool, arguments);
        assert!(
            error.contains("no Bloomberg runtime library could be found or loaded"),
            "{tool}: {error}"
        );
        listed.retain(|name| name != tool);
    }
    assert!(listed.is_empty(), "tools without a call here: {listed:?}");
    session.close();
}

#[test]
fn a_runtime_supplied_after_a_failed_call_is_used_by_the_next_one() {
    let runtime = SYNTHETIC_RUNTIME.as_path();
    let dir = empty_dir("calls");
    let mut session = Session::start(command().env("XBBG_MCP_LIB_DIR", &dir));
    session.handshake();
    let arguments = json!({"tickers": ["IBM US Equity"], "fields": ["PX_LAST"]});

    let error = session.failed_call("bdp", arguments.clone());
    for part in [
        "no Bloomberg runtime library could be found or loaded",
        &format!("{}: holds no Bloomberg runtime library", dir.display()),
        "XBBG_MCP_LIB_DIR names the runtime to use, so nothing else was tried; correct it",
    ] {
        assert!(error.contains(part), "no {part:?} in:\n{error}");
    }

    fs::copy(runtime, dir.join(LIBRARY)).expect("supply the runtime");
    // This runtime creates no session, so the call still fails, but in the engine.
    let next = session.failed_call("bdp", arguments);
    assert!(!next.contains("no Bloomberg runtime library"), "{next}");

    let log = session.close();
    assert!(log.contains(&error), "stderr:\n{log}");
    // Only messages were read from stdout, so what the library printed there went to the log.
    assert!(log.contains("synthetic SDK output"), "stderr:\n{log}");
}

#[cfg(windows)]
#[test]
fn a_host_that_lists_its_streams_for_c_runtimes_reads_only_messages_too() {
    let runtime = SYNTHETIC_RUNTIME.as_path();
    let dir = empty_dir("listed-streams");
    fs::copy(runtime, dir.join(LIBRARY)).expect("supply the runtime");
    let mut host = isolated(Command::new(runtime.with_file_name("host.exe")));
    host.arg(env!("CARGO_BIN_EXE_xbbg-mcp"));
    let mut session = Session::start(host.env("XBBG_MCP_LIB_DIR", &dir));
    session.handshake();

    let arguments = json!({"tickers": ["IBM US Equity"], "fields": ["PX_LAST"]});
    session.failed_call("bdp", arguments);

    let log = session.close();
    assert!(log.contains("synthetic SDK output"), "stderr:\n{log}");
}

#[test]
fn a_download_in_progress_delays_neither_the_handshake_nor_the_exit() {
    let home = empty_dir("download");
    let source = TcpListener::bind("127.0.0.1:0").expect("bind a local port");
    let address = source.local_addr().expect("the local address");
    let (asked, was_asked) = mpsc::channel();
    // Accepts the connection and never answers.
    thread::spawn(move || {
        let connection = source.accept();
        let _ = asked.send(());
        thread::sleep(TIMEOUT * 2);
        drop(connection);
    });
    let mut session = Session::start(
        command()
            .env("XBBG_SDK_SOURCE", format!("pypi:http://{address}/simple/"))
            .env("XBBG_CACHE_DIR", home.join("cache"))
            .env("NO_PROXY", "127.0.0.1")
            .env("RUST_LOG", "info")
            .env("HOME", &home)
            .env_remove("LD_LIBRARY_PATH")
            .env_remove("DYLD_LIBRARY_PATH")
            .env_remove("DYLD_FALLBACK_LIBRARY_PATH"),
    );

    session.handshake();

    let started = Instant::now();
    while was_asked.try_recv().is_err() {
        // A Terminal or a system-wide library is found without any variable, and then nothing is
        // downloaded.
        if session.log().contains("loaded the Bloomberg runtime") {
            break;
        }
        assert!(
            started.elapsed() < TIMEOUT,
            "no download; stderr:\n{}",
            session.log()
        );
        thread::sleep(Duration::from_millis(10));
    }
    session.close();
}

#[test]
fn invalid_settings_stop_the_server_before_it_looks_for_a_runtime() {
    let output = command()
        .env("XBBG_MCP_LIB_DIR", empty_dir("settings"))
        .env("XBBG_MCP_REQUEST_POOL_SIZE", "0")
        .output()
        .expect("run xbbg-mcp");

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let log = String::from_utf8_lossy(&output.stderr);
    assert!(
        log.contains(
            "xbbg-mcp: invalid configuration: XBBG_MCP_REQUEST_POOL_SIZE must be greater than zero"
        ),
        "{log}"
    );
    assert!(!log.contains("Bloomberg runtime"), "{log}");
}
