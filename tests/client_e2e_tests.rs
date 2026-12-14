use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use agent_bus::config::{CLIENT_JS, VERSION};
use agent_bus::hub::{router, HubState};
use agent_bus::store::Store;
use serde_json::{json, Value};
use tempfile::tempdir;

fn client_script_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("client")
        .join("abus.mjs")
}

async fn spawn_test_hub() -> (String, tokio::task::JoinHandle<()>) {
    let store = Store::open_in_memory(16).unwrap();
    let state = HubState::new(store);
    let app = router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thin_js_client_cli_roundtrip_and_wait_timeout() {
    let (url, _hub) = spawn_test_hub().await;
    let script = client_script_path();

    let run = |args: &[&str]| {
        Command::new("node")
            .arg(&script)
            .args(args)
            .output()
            .expect("node must be available to run client E2E tests")
    };

    // --version
    let ver = run(&["--version"]);
    assert!(ver.status.success());
    assert_eq!(String::from_utf8_lossy(&ver.stdout).trim(), VERSION);

    // doctor --json
    let doc = run(&["--url", &url, "--json", "doctor"]);
    assert!(
        doc.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&doc.stderr)
    );
    let doc_json: Value = serde_json::from_slice(&doc.stdout).unwrap();
    assert_eq!(doc_json["db_ok"], true);
    assert_eq!(doc_json["client_up_to_date"], true);

    // send -> inbox -> ack
    let sent = run(&[
        "--url",
        &url,
        "--agent",
        "devbox-claude",
        "--json",
        "send",
        "--to",
        "mac-antigravity",
        "--subject",
        "E2E",
        "--body",
        "Hello from thin client",
    ]);
    assert!(sent.status.success());
    let sent_json: Value = serde_json::from_slice(&sent.stdout).unwrap();
    assert_eq!(sent_json["id"], 1);

    let inbox = run(&[
        "--url",
        &url,
        "--agent",
        "mac-antigravity",
        "--json",
        "inbox",
    ]);
    assert!(inbox.status.success());
    let inbox_json: Value = serde_json::from_slice(&inbox.stdout).unwrap();
    assert_eq!(inbox_json["messages"].as_array().unwrap().len(), 1);

    let ack = run(&[
        "--url",
        &url,
        "--agent",
        "mac-antigravity",
        "--json",
        "ack",
        "1",
    ]);
    assert!(ack.status.success());
    let ack_json: Value = serde_json::from_slice(&ack.stdout).unwrap();
    assert_eq!(ack_json["acked"], 1);

    // wait --once --timeout 1 -> exit 124
    let wait = run(&[
        "--url",
        &url,
        "--agent",
        "mac-antigravity",
        "--json",
        "wait",
        "--once",
        "--timeout",
        "1",
    ]);
    assert_eq!(wait.status.code(), Some(124));

    // artifact put -> list -> get --raw
    let put = run(&[
        "--url",
        &url,
        "--agent",
        "devbox-claude",
        "--json",
        "artifact",
        "put",
        "--name",
        "hello.txt",
        "--content",
        "tiny payload",
    ]);
    assert!(put.status.success());

    let raw = run(&["--url", &url, "artifact", "get", "1", "--raw"]);
    assert!(raw.status.success());
    assert_eq!(raw.stdout, b"tiny payload");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thin_js_client_mcp_claude_channel_pushes_queued_and_live() {
    let (url, _hub) = spawn_test_hub().await;
    let http = reqwest::Client::new();

    // Queue a message before MCP connects
    http.post(format!("{url}/v1/messages"))
        .json(&json!({
            "from": "mac-antigravity",
            "to": "isolated-claude",
            "subject": "Queued",
            "body": "Queued body"
        }))
        .send()
        .await
        .unwrap();

    let mut child = Command::new("node")
        .arg(client_script_path())
        .args([
            "--url",
            &url,
            "--agent",
            "isolated-claude",
            "mcp",
            "--harness",
            "claude-code",
            "--claude-channel",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();

    // Read lines in a blocking thread so we can send HTTP live messages concurrently
    let (line_tx, mut line_rx) = tokio::sync::mpsc::channel::<Value>(16);
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines().map_while(Result::ok) {
            if let Ok(v) = serde_json::from_str::<Value>(&line) {
                if line_tx.blocking_send(v).is_err() {
                    break;
                }
            }
        }
    });

    // 1. initialize
    writeln!(
        stdin,
        "{}",
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })
    )
    .unwrap();
    stdin.flush().unwrap();

    let init_resp = tokio::time::timeout(Duration::from_secs(5), line_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(init_resp["id"], 1);
    assert!(init_resp["result"]["capabilities"]["experimental"]["claude/channel"].is_object());

    // 2. queued catch-up notification
    let queued = tokio::time::timeout(Duration::from_secs(5), line_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queued["method"], "notifications/claude/channel");
    assert_eq!(queued["params"]["content"], "Queued body");
    let meta = queued["params"]["meta"].as_object().unwrap();
    for (k, v) in meta {
        assert!(k
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'));
        assert!(v.is_string());
    }

    // 3. live message arrives over SSE -> pushed as notification
    http.post(format!("{url}/v1/messages"))
        .json(&json!({
            "from": "mac-gpt",
            "to": "isolated-claude",
            "kind": "fyi",
            "subject": "Live",
            "body": "Live body"
        }))
        .send()
        .await
        .unwrap();

    let live = tokio::time::timeout(Duration::from_secs(5), line_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(live["method"], "notifications/claude/channel");
    assert_eq!(live["params"]["content"], "Live body");
    assert_eq!(live["params"]["meta"]["from"], "mac-gpt");

    // 4. reply via bus_send tool
    writeln!(
        stdin,
        "{}",
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "bus_send",
                "arguments": {
                    "to": "mac-antigravity",
                    "kind": "reply",
                    "reply_to": 1,
                    "body": "Handled"
                }
            }
        })
    )
    .unwrap();
    stdin.flush().unwrap();

    let send_resp = tokio::time::timeout(Duration::from_secs(5), line_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(send_resp["id"], 2);
    assert_eq!(send_resp["result"]["isError"], false);

    drop(stdin);
    let status = child.wait().unwrap();
    assert!(status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thin_js_client_antigravity_hook_and_fail_open() {
    let (url, _hub) = spawn_test_hub().await;
    let http = reqwest::Client::new();
    let script = client_script_path();

    http.post(format!("{url}/v1/messages"))
        .json(&json!({
            "from": "devbox-claude",
            "to": "mac-antigravity",
            "subject": "Task",
            "body": "Run tests"
        }))
        .send()
        .await
        .unwrap();

    // PreInvocation returns injectSteps
    let mut child = Command::new("node")
        .arg(&script)
        .args([
            "--url",
            &url,
            "--agent",
            "mac-antigravity",
            "hook",
            "antigravity",
            "--event",
            "pre-invocation",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(b"{}").unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let val: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(val["injectSteps"][0]["content"]
        .as_str()
        .unwrap()
        .contains("Run tests"));

    // Unreachable hub -> strictly fail-open `{}` with exit code 0
    let mut offline = Command::new("node")
        .arg(&script)
        .args([
            "--url",
            "http://127.0.0.1:1",
            "--agent",
            "mac-antigravity",
            "hook",
            "antigravity",
            "--event",
            "pre-invocation",
            "--timeout-ms",
            "500",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    offline.stdin.as_mut().unwrap().write_all(b"{}").unwrap();
    let offline_out = offline.wait_with_output().unwrap();
    assert!(offline_out.status.success());
    assert_eq!(String::from_utf8_lossy(&offline_out.stdout).trim(), "{}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thin_js_client_self_update_and_isolated_install_sh() {
    let (url, _hub) = spawn_test_hub().await;
    let dir = tempdir().unwrap();

    // 1. Test atomic self-update from an older fake version `0.0.1`
    let copy_path = dir.path().join("abus.mjs");
    let fake_old = CLIENT_JS.replace(
        &format!("CLIENT_VERSION = '{VERSION}'"),
        "CLIENT_VERSION = '0.0.1'",
    );
    std::fs::write(&copy_path, fake_old).unwrap();

    let upd = Command::new("node")
        .arg(&copy_path)
        .args(["--url", &url, "--json", "self-update"])
        .output()
        .unwrap();
    assert!(
        upd.status.success(),
        "self-update failed: {}",
        String::from_utf8_lossy(&upd.stderr)
    );
    let upd_json: Value = serde_json::from_slice(&upd.stdout).unwrap();
    assert_eq!(upd_json["updated"], true);
    assert_eq!(upd_json["from"], "0.0.1");
    assert_eq!(upd_json["to"], VERSION);

    let after_ver = Command::new("node")
        .arg(&copy_path)
        .arg("--version")
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&after_ver.stdout).trim(), VERSION);

    // 2. Test autonomous non-interactive install.sh in an isolated ABUS_INSTALL_DIR
    let install_dir = dir.path().join("isolated-bin");
    let script_body = reqwest::get(format!("{url}/client/install.sh"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();

    let mut sh = Command::new("sh")
        .env("ABUS_INSTALL_DIR", &install_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    sh.stdin
        .as_mut()
        .unwrap()
        .write_all(script_body.as_bytes())
        .unwrap();
    let sh_out = sh.wait_with_output().unwrap();
    assert!(
        sh_out.status.success(),
        "install.sh failed: {}",
        String::from_utf8_lossy(&sh_out.stderr)
    );

    let installed_bin = install_dir.join("abus");
    let doc = Command::new(&installed_bin)
        .args(["--url", &url, "--json", "doctor"])
        .output()
        .unwrap();
    assert!(doc.status.success());
    let doc_json: Value = serde_json::from_slice(&doc.stdout).unwrap();
    assert_eq!(doc_json["client_up_to_date"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thin_js_client_deduplicates_instances_and_pushes_offline_notice() {
    let (url, _hub) = spawn_test_hub().await;
    let script = client_script_path();

    // 1. Start collaborating peer `observer-claude` with --claude-channel
    let mut observer = Command::new("node")
        .arg(&script)
        .args([
            "--url",
            &url,
            "--agent",
            "observer-claude",
            "mcp",
            "--harness",
            "claude-code",
            "--claude-channel",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut obs_in = observer.stdin.take().unwrap();
    let obs_out = observer.stdout.take().unwrap();
    let (obs_tx, mut obs_rx) = tokio::sync::mpsc::channel::<Value>(16);
    std::thread::spawn(move || {
        for line in BufReader::new(obs_out).lines().map_while(Result::ok) {
            if let Ok(v) = serde_json::from_str::<Value>(&line) {
                if obs_tx.blocking_send(v).is_err() {
                    break;
                }
            }
        }
    });

    writeln!(
        obs_in,
        "{}",
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })
    )
    .unwrap();
    obs_in.flush().unwrap();
    let obs_init = tokio::time::timeout(Duration::from_secs(5), obs_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(obs_init["result"]["instructions"]
        .as_str()
        .unwrap()
        .contains("observer-claude"));

    // 2. Start TWO concurrent MCP processes asking for the same name `worker-a`
    let spawn_worker = || {
        Command::new("node")
            .arg(&script)
            .args([
                "--url",
                &url,
                "--agent",
                "worker-a",
                "mcp",
                "--harness",
                "claude-code",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };

    let mut w1 = spawn_worker();
    let mut w1_in = w1.stdin.take().unwrap();
    let mut w1_out = BufReader::new(w1.stdout.take().unwrap());
    writeln!(
        w1_in,
        "{}",
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })
    )
    .unwrap();
    w1_in.flush().unwrap();
    let mut line1 = String::new();
    w1_out.read_line(&mut line1).unwrap();
    let w1_init: Value = serde_json::from_str(line1.trim()).unwrap();
    assert!(w1_init["result"]["instructions"]
        .as_str()
        .unwrap()
        .contains("\"worker-a\""));

    // Second concurrent worker automatically gets `worker-a-2`
    let mut w2 = spawn_worker();
    let mut w2_in = w2.stdin.take().unwrap();
    let mut w2_out = BufReader::new(w2.stdout.take().unwrap());
    writeln!(
        w2_in,
        "{}",
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })
    )
    .unwrap();
    w2_in.flush().unwrap();
    let mut line2 = String::new();
    w2_out.read_line(&mut line2).unwrap();
    let w2_init: Value = serde_json::from_str(line2.trim()).unwrap();
    assert!(w2_init["result"]["instructions"]
        .as_str()
        .unwrap()
        .contains("\"worker-a-2\""));

    // 3. w1 sends a message to observer-claude so they are active collaborators
    writeln!(
        w1_in,
        "{}",
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "bus_send",
                "arguments": {
                    "to": "observer-claude",
                    "subject": "Collab",
                    "body": "Starting work"
                }
            }
        })
    )
    .unwrap();
    w1_in.flush().unwrap();
    let mut send_line = String::new();
    w1_out.read_line(&mut send_line).unwrap();

    // Observer receives the collaboration message over claude/channel
    let collab_notif = tokio::time::timeout(Duration::from_secs(5), obs_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(collab_notif["method"], "notifications/claude/channel");
    assert_eq!(collab_notif["params"]["meta"]["from"], "worker-a");
    let collab_thread = collab_notif["params"]["meta"]["thread_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 4. Close w1 -> w1 notifies hub on exit -> observer immediately receives offline FYI on same thread
    drop(w1_in);
    assert!(w1.wait().unwrap().success());

    let offline_notif = tokio::time::timeout(Duration::from_secs(5), obs_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(offline_notif["method"], "notifications/claude/channel");
    assert_eq!(offline_notif["params"]["meta"]["from"], "agent-bus");
    assert_eq!(offline_notif["params"]["meta"]["kind"], "fyi");
    assert_eq!(offline_notif["params"]["meta"]["thread_id"], collab_thread);
    assert!(offline_notif["params"]["content"]
        .as_str()
        .unwrap()
        .contains("worker-a"));

    // 5. Clean up w2 and observer
    drop(w2_in);
    assert!(w2.wait().unwrap().success());
    drop(obs_in);
    assert!(observer.wait().unwrap().success());
}
