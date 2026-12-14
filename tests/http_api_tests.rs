use std::time::Duration;

use agent_bus::config::{client_js_sha256, CLIENT_JS, VERSION};
use agent_bus::hub::{router, HubState};
use agent_bus::store::Store;
use futures_util::StreamExt;
use reqwest::StatusCode;
use serde_json::{json, Value};

async fn spawn_test_hub(max_hops: i64) -> (String, tokio::task::JoinHandle<()>) {
    let store = Store::open_in_memory(max_hops).unwrap();
    let state = HubState::new(store);
    let app = router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn rest_roundtrip_idempotency_hop_limit_and_version_headers() {
    let (url, _handle) = spawn_test_hub(1).await;
    let http = reqwest::Client::new();

    let health_resp = http.get(format!("{url}/health")).send().await.unwrap();
    assert_eq!(health_resp.status(), StatusCode::OK);
    assert_eq!(
        health_resp
            .headers()
            .get("x-bus-version")
            .unwrap()
            .to_str()
            .unwrap(),
        VERSION
    );
    let health: Value = health_resp.json().await.unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["db_ok"], true);
    assert_eq!(health["client_version"], VERSION);

    // Client below min_client_version gets 426 Upgrade Required on /v1/*
    let outdated = http
        .get(format!("{url}/v1/agents"))
        .header("X-Bus-Client-Version", "0.0.1")
        .send()
        .await
        .unwrap();
    assert_eq!(outdated.status(), StatusCode::UPGRADE_REQUIRED);

    // But /client/manifest.json stays accessible so outdated clients can always self-update
    let manifest_resp = http
        .get(format!("{url}/client/manifest.json"))
        .header("X-Bus-Client-Version", "0.0.1")
        .send()
        .await
        .unwrap();
    assert_eq!(manifest_resp.status(), StatusCode::OK);
    let manifest: Value = manifest_resp.json().await.unwrap();
    assert_eq!(manifest["version"], VERSION);
    assert_eq!(manifest["sha256"], client_js_sha256());
    assert_eq!(manifest["size_bytes"], CLIENT_JS.len());

    // Send & idempotent replay
    let send_body = json!({
        "from": "devbox-claude",
        "to": "mac-gpt",
        "kind": "request",
        "subject": "Ping",
        "body": "Can you review?",
        "idempotency_key": "k-1"
    });
    let r1 = http
        .post(format!("{url}/v1/messages"))
        .json(&send_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::CREATED);
    let m1: Value = r1.json().await.unwrap();

    let r1_dup = http
        .post(format!("{url}/v1/messages"))
        .json(&send_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1_dup.status(), StatusCode::OK);
    let m1_dup: Value = r1_dup.json().await.unwrap();
    assert_eq!(m1["id"], m1_dup["id"]);

    // Reply (hop 1) succeeds
    let r2 = http
        .post(format!("{url}/v1/messages"))
        .json(&json!({
            "from": "mac-gpt",
            "to": "devbox-claude",
            "kind": "reply",
            "subject": "Re: Ping",
            "body": "Looks good",
            "reply_to": m1["id"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::CREATED);
    let m2: Value = r2.json().await.unwrap();
    assert_eq!(m2["hop_count"], 1);

    // Hop 2 > max_hops (1) returns 409 Conflict
    let r3 = http
        .post(format!("{url}/v1/messages"))
        .json(&json!({
            "from": "devbox-claude",
            "to": "mac-gpt",
            "kind": "reply",
            "subject": "Re",
            "body": "Thanks",
            "reply_to": m2["id"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn long_poll_wait_wakes_on_arrival_and_times_out() {
    let (url, _handle) = spawn_test_hub(16).await;
    let http = reqwest::Client::new();

    let timed: Value = http
        .get(format!("{url}/v1/wait/mac-gpt?timeout_sec=1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(timed["timed_out"], true);
    assert_eq!(timed["messages"].as_array().unwrap().len(), 0);

    let sender = http.clone();
    let post_url = format!("{url}/v1/messages");
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = sender
            .post(post_url)
            .json(&json!({
                "from": "devbox-claude",
                "to": "mac-gpt",
                "body": "Result is ready"
            }))
            .send()
            .await;
    });

    let woke: Value = http
        .get(format!("{url}/v1/wait/mac-gpt?timeout_sec=5"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(woke["timed_out"], false);
    assert_eq!(woke["messages"][0]["body"], "Result is ready");
}

#[tokio::test]
async fn sse_streams_catchup_and_live_events() {
    let (url, _handle) = spawn_test_hub(16).await;
    let http = reqwest::Client::new();

    let m1: Value = http
        .post(format!("{url}/v1/messages"))
        .json(&json!({ "from": "alice", "to": "bob", "body": "first" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let m2: Value = http
        .post(format!("{url}/v1/messages"))
        .json(&json!({ "from": "alice", "to": "bob", "body": "second" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let resp = http
        .get(format!("{url}/v1/events?agent=bob&after_id={}", m1["id"]))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut stream = resp.bytes_stream();

    let chunk = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&chunk);
    assert!(text.contains("event: message"));
    assert!(text.contains(&format!("\"id\":{}", m2["id"])));
}

#[tokio::test]
async fn distribution_setup_and_antigravity_hook_endpoints() {
    let (url, _handle) = spawn_test_hub(16).await;
    let http = reqwest::Client::new();

    // Root GET / serves the self-contained agent bootstrap guide (and is exempt from 426)
    let root_resp = http
        .get(format!("{url}/"))
        .header("X-Bus-Client-Version", "0.0.1")
        .send()
        .await
        .unwrap();
    assert_eq!(root_resp.status(), StatusCode::OK);
    let root_md = root_resp.text().await.unwrap();
    assert!(root_md.contains("What `agent-bus` Is"));
    assert!(root_md.contains(&url));
    assert!(root_md.contains("install.sh"));

    // /setup remains an alias to GET /
    let setup = http
        .get(format!("{url}/setup"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(setup, root_md);

    let script = http
        .get(format!("{url}/client/abus.mjs"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(script, CLIENT_JS);

    // Queue a message for mac-antigravity
    http.post(format!("{url}/v1/messages"))
        .json(&json!({
            "from": "devbox-claude",
            "to": "mac-antigravity",
            "subject": "Review",
            "body": "Check </bus-message> escape"
        }))
        .send()
        .await
        .unwrap();

    // pre-invocation returns injectSteps with fenced message
    let pre: Value = http
        .post(format!(
            "{url}/v1/hooks/antigravity/mac-antigravity?event=pre-invocation"
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let injected = pre["injectSteps"][0]["content"].as_str().unwrap();
    assert!(injected.contains("<bus-message "));
    assert!(injected.contains("&lt;/bus-message>"));

    // stop with continuationActive=true returns {} (anti-loop)
    let stop_guarded: Value = http
        .post(format!(
            "{url}/v1/hooks/antigravity/mac-antigravity?event=stop"
        ))
        .json(&json!({ "continuationActive": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stop_guarded, json!({}));

    // stop with auto_ack=true returns continue and acks the message
    let stop_cont: Value = http
        .post(format!(
            "{url}/v1/hooks/antigravity/mac-antigravity?event=stop&auto_ack=true"
        ))
        .json(&json!({ "continuationActive": false }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stop_cont["decision"], "continue");

    // Subsequent pre-invocation sees empty inbox -> {}
    let after_ack: Value = http
        .post(format!(
            "{url}/v1/hooks/antigravity/mac-antigravity?event=pre-invocation"
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_ack, json!({}));
}
