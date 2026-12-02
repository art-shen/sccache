#[cfg(not(target_os = "macos"))]
use std::{net::TcpListener, process::Command};

use serial_test::serial;

#[test]
#[serial]
// test fails intermittently on macos:
// https://github.com/mozilla/sccache/issues/234
#[cfg(not(target_os = "macos"))]
fn test_server_port_in_use() {
    // Bind an arbitrary free port.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sccache = env!("CARGO_BIN_EXE_sccache");
    let output = Command::new(sccache)
        .arg("--start-server")
        .env(
            "SCCACHE_SERVER_PORT",
            listener.local_addr().unwrap().port().to_string(),
        )
        .env_remove("SCCACHE_SERVER_UDS")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let s = String::from_utf8_lossy(&output.stderr);
    const MSG: &str = "Server startup failed:";
    assert!(
        s.contains(MSG),
        "Output did not contain '{}':\n========\n{}\n========",
        MSG,
        s
    );
}

#[test]
#[serial]
#[cfg(unix)]
fn test_server_starts_under_a_long_tmpdir() {
    use std::{net::TcpListener, process::Command};

    // A compile's TMPDIR can be a long per-job directory. The startup socket is
    // made under it, and a Unix socket path is capped near 104 bytes on macOS
    // and 108 on Linux, so binding it failed the whole compile.
    let base = tempfile::tempdir().unwrap();
    let long = base.path().join("t".repeat(120));
    std::fs::create_dir(&long).unwrap();
    let conf = base.path().join("config");
    std::fs::write(&conf, "").unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
        .to_string();
    let sccache = env!("CARGO_BIN_EXE_sccache");
    let run = |arg: &str| {
        Command::new(sccache)
            .arg(arg)
            .env("TMPDIR", &long)
            .env("SCCACHE_SERVER_PORT", &port)
            .env("SCCACHE_CONF", &conf)
            .env("SCCACHE_DIR", base.path().join("cache"))
            .env_remove("SCCACHE_SERVER_UDS")
            .output()
            .unwrap()
    };
    let start = run("--start-server");
    let stop = run("--stop-server");
    assert!(
        start.status.success(),
        "{}",
        String::from_utf8_lossy(&start.stderr)
    );
    assert!(
        stop.status.success(),
        "{}",
        String::from_utf8_lossy(&stop.stderr)
    );
}
