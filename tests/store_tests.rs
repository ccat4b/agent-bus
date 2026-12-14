use agent_bus::config::now_ms;
use agent_bus::error::BusError;
use agent_bus::model::{
    ArtifactEncoding, HeartbeatRequest, InboxQuery, InboxState, ListArtifactsQuery, MessageKind,
    PutArtifactRequest, RegisterAgentRequest, SendMessageRequest,
};
use agent_bus::store::Store;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde_json::json;
use tempfile::tempdir;

fn send_req(from: &str, to: &str, body: &str) -> SendMessageRequest {
    SendMessageRequest {
        from: from.to_string(),
        to: to.to_string(),
        kind: MessageKind::Request,
        subject: "test".to_string(),
        body: body.to_string(),
        thread_id: None,
        reply_to: None,
        idempotency_key: None,
    }
}

#[test]
fn store_persists_across_reopen_and_tracks_unread() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("bus.db");

    {
        let store = Store::open(&db_path, 16).unwrap();
        assert!(store.health_check().unwrap());

        store
            .register_agent(&RegisterAgentRequest {
                name: "devbox-claude".to_string(),
                harness: "claude-code".to_string(),
                status: "online".to_string(),
                capabilities: json!({ "channel": true }),
                instance_id: Some("inst-1".to_string()),
                auto_suffix: false,
            })
            .unwrap();
        store
            .heartbeat(
                "mac-antigravity",
                &HeartbeatRequest {
                    harness: Some("antigravity".to_string()),
                    status: Some("online".to_string()),
                    instance_id: None,
                },
            )
            .unwrap();

        let res = store
            .send_message(&send_req("devbox-claude", "mac-antigravity", "hello"))
            .unwrap();
        assert!(res.created);
        assert_eq!(res.message.thread_id, format!("t-{}", res.message.id));
        assert_eq!(res.message.hop_count, 0);
    }

    let store = Store::open(&db_path, 16).unwrap();
    let agents = store.list_agents(false).unwrap();
    assert_eq!(agents.len(), 2);
    let ag = agents.iter().find(|a| a.name == "mac-antigravity").unwrap();
    assert_eq!(ag.unread_count, 1);
    assert!(ag.online);
}

#[test]
fn inbox_fifo_pagination_and_ack_semantics() {
    let store = Store::open_in_memory(16).unwrap();
    let mut ids = Vec::new();
    for i in 1..=5 {
        let res = store
            .send_message(&send_req("alice", "bob", &format!("msg-{i}")))
            .unwrap();
        ids.push(res.message.id);
    }

    let page1 = store
        .inbox(
            "bob",
            &InboxQuery {
                state: InboxState::Queued,
                after_id: 0,
                thread_id: None,
                limit: Some(2),
            },
        )
        .unwrap();
    assert_eq!(page1.messages.len(), 2);
    assert!(page1.has_more);
    assert_eq!(page1.messages[0].body, "msg-1");
    assert_eq!(page1.messages[1].body, "msg-2");

    let err = store.ack_message(ids[0], Some("charlie")).unwrap_err();
    assert!(matches!(err, BusError::Forbidden(_)));

    let acked1 = store.ack_message(ids[0], Some("bob")).unwrap();
    assert!(acked1.acked_at_ms.is_some());
    let acked1_again = store.ack_message(ids[0], Some("bob")).unwrap();
    assert_eq!(acked1.acked_at_ms, acked1_again.acked_at_ms);

    let newly_acked = store.batch_ack("bob", &[ids[0], ids[1], ids[2]]).unwrap();
    assert_eq!(newly_acked, 2);

    let remaining = store
        .inbox(
            "bob",
            &InboxQuery {
                state: InboxState::Queued,
                after_id: 0,
                thread_id: None,
                limit: Some(50),
            },
        )
        .unwrap();
    assert_eq!(remaining.messages.len(), 2);
    assert_eq!(remaining.messages[0].id, ids[3]);
    assert_eq!(remaining.messages[1].id, ids[4]);
}

#[test]
fn idempotent_send_and_hop_limit_guard() {
    let store = Store::open_in_memory(2).unwrap();

    let mut req = send_req("alice", "bob", "root");
    req.idempotency_key = Some("idem-1".to_string());
    let first = store.send_message(&req).unwrap();
    assert!(first.created);

    let dup = store.send_message(&req).unwrap();
    assert!(!dup.created);
    assert_eq!(dup.message.id, first.message.id);

    let reply1 = store
        .send_message(&SendMessageRequest {
            from: "bob".to_string(),
            to: "alice".to_string(),
            kind: MessageKind::Reply,
            subject: "re".to_string(),
            body: "hop 1".to_string(),
            thread_id: None,
            reply_to: Some(first.message.id),
            idempotency_key: None,
        })
        .unwrap();
    assert_eq!(reply1.message.thread_id, first.message.thread_id);
    assert_eq!(reply1.message.hop_count, 1);

    let reply2 = store
        .send_message(&SendMessageRequest {
            from: "alice".to_string(),
            to: "bob".to_string(),
            kind: MessageKind::Reply,
            subject: "re".to_string(),
            body: "hop 2".to_string(),
            thread_id: Some(first.message.thread_id.clone()),
            reply_to: Some(reply1.message.id),
            idempotency_key: None,
        })
        .unwrap();
    assert_eq!(reply2.message.hop_count, 2);

    let err = store
        .send_message(&SendMessageRequest {
            from: "bob".to_string(),
            to: "alice".to_string(),
            kind: MessageKind::Reply,
            subject: "re".to_string(),
            body: "hop 3".to_string(),
            thread_id: Some(first.message.thread_id),
            reply_to: Some(reply2.message.id),
            idempotency_key: None,
        })
        .unwrap_err();
    assert!(matches!(err, BusError::HopLimitExceeded(_)));
}

#[test]
fn artifacts_utf8_and_binary_roundtrip() {
    let store = Store::open_in_memory(16).unwrap();

    let text_meta = store
        .put_artifact(&PutArtifactRequest {
            name: "plan.md".to_string(),
            mime_type: "text/markdown".to_string(),
            created_by: "alice".to_string(),
            thread_id: Some("t-1".to_string()),
            message_id: None,
            content: "# Plan\nHello".to_string(),
            encoding: ArtifactEncoding::Utf8,
        })
        .unwrap();
    let fetched = store.get_artifact(text_meta.id).unwrap();
    assert_eq!(fetched.encoding, ArtifactEncoding::Utf8);
    assert_eq!(fetched.content, "# Plan\nHello");

    let binary = vec![0xFFu8, 0x00, 0xFE, 0x42];
    let bin_meta = store
        .put_artifact(&PutArtifactRequest {
            name: "blob.bin".to_string(),
            mime_type: "application/octet-stream".to_string(),
            created_by: "alice".to_string(),
            thread_id: Some("t-1".to_string()),
            message_id: None,
            content: BASE64.encode(&binary),
            encoding: ArtifactEncoding::Base64,
        })
        .unwrap();
    let bin_detail = store.get_artifact(bin_meta.id).unwrap();
    assert_eq!(bin_detail.encoding, ArtifactEncoding::Base64);
    assert_eq!(BASE64.decode(bin_detail.content).unwrap(), binary);

    let listed = store
        .list_artifacts(&ListArtifactsQuery {
            thread_id: Some("t-1".to_string()),
            created_by: None,
            limit: None,
        })
        .unwrap();
    assert_eq!(listed.len(), 2);
}

#[test]
fn prune_removes_old_acked_and_keeps_queued() {
    let store = Store::open_in_memory(16).unwrap();
    let m1 = store
        .send_message(&send_req("alice", "bob", "acked msg"))
        .unwrap()
        .message;
    let m2 = store
        .send_message(&SendMessageRequest {
            from: "bob".to_string(),
            to: "alice".to_string(),
            kind: MessageKind::Reply,
            subject: "re".to_string(),
            body: "queued reply".to_string(),
            thread_id: None,
            reply_to: Some(m1.id),
            idempotency_key: None,
        })
        .unwrap()
        .message;

    store.ack_message(m1.id, Some("bob")).unwrap();
    store
        .put_artifact(&PutArtifactRequest {
            name: "a.txt".to_string(),
            mime_type: "text/plain".to_string(),
            created_by: "alice".to_string(),
            thread_id: Some(m1.thread_id.clone()),
            message_id: Some(m1.id),
            content: "hello".to_string(),
            encoding: ArtifactEncoding::Utf8,
        })
        .unwrap();

    // Cutoff in the future: deletes acked m1 + its artifact, keeps queued m2 (with detached reply_to)
    let stats = store.prune_before(now_ms() + 10_000, false).unwrap();
    assert_eq!(stats.deleted_messages, 1);
    assert_eq!(stats.deleted_artifacts, 1);
    assert!(store.get_message(m1.id).is_err());
    let surviving = store.get_message(m2.id).unwrap();
    assert_eq!(surviving.reply_to, None);
}

#[test]
fn register_auto_suffix_deduplicates_active_instances_and_reclaims_offline() {
    let store = Store::open_in_memory(16).unwrap();

    let a1 = store
        .register_agent(&RegisterAgentRequest {
            name: "devbox-claude".to_string(),
            harness: "claude-code".to_string(),
            status: "online".to_string(),
            capabilities: json!({}),
            instance_id: Some("inst-a".to_string()),
            auto_suffix: true,
        })
        .unwrap();
    assert_eq!(a1.name, "devbox-claude");

    // Second live instance with same desired name gets `-2`
    let a2 = store
        .register_agent(&RegisterAgentRequest {
            name: "devbox-claude".to_string(),
            harness: "claude-code".to_string(),
            status: "online".to_string(),
            capabilities: json!({}),
            instance_id: Some("inst-b".to_string()),
            auto_suffix: true,
        })
        .unwrap();
    assert_eq!(a2.name, "devbox-claude-2");

    // Re-registering with the SAME instance_id keeps its name
    let a1_same = store
        .register_agent(&RegisterAgentRequest {
            name: "devbox-claude".to_string(),
            harness: "claude-code".to_string(),
            status: "online".to_string(),
            capabilities: json!({}),
            instance_id: Some("inst-a".to_string()),
            auto_suffix: true,
        })
        .unwrap();
    assert_eq!(a1_same.name, "devbox-claude");

    // Mark inst-a offline -> new inst-c reclaims `devbox-claude`
    let (marked, _) = store
        .mark_offline("devbox-claude", Some("inst-a"), "exit")
        .unwrap();
    assert!(marked);

    let a3 = store
        .register_agent(&RegisterAgentRequest {
            name: "devbox-claude".to_string(),
            harness: "claude-code".to_string(),
            status: "online".to_string(),
            capabilities: json!({}),
            instance_id: Some("inst-c".to_string()),
            auto_suffix: true,
        })
        .unwrap();
    assert_eq!(a3.name, "devbox-claude");
}

#[test]
fn offline_and_stale_reaper_notify_only_online_collaborating_peers() {
    let store = Store::open_in_memory(16).unwrap();

    for name in ["alice", "bob", "charlie"] {
        store
            .register_agent(&RegisterAgentRequest {
                name: name.to_string(),
                harness: "claude-code".to_string(),
                status: "online".to_string(),
                capabilities: json!({}),
                instance_id: Some(format!("inst-{name}")),
                auto_suffix: false,
            })
            .unwrap();
    }

    // alice collaborates with bob (not charlie)
    let msg = store
        .send_message(&send_req("alice", "bob", "working together"))
        .unwrap()
        .message;

    // Stale instance_id disconnect is ignored
    let (ignored, notes) = store
        .mark_offline("alice", Some("wrong-inst"), "stale")
        .unwrap();
    assert!(!ignored);
    assert!(notes.is_empty());

    // Real disconnect notifies bob on their active thread, NOT charlie
    let (marked, notes) = store
        .mark_offline("alice", Some("inst-alice"), "stdin closed")
        .unwrap();
    assert!(marked);
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].from, "agent-bus");
    assert_eq!(notes[0].to, "bob");
    assert_eq!(notes[0].kind, MessageKind::Fyi);
    assert_eq!(notes[0].thread_id, msg.thread_id);
    assert!(notes[0].body.contains("alice"));
    assert!(notes[0].body.contains("stdin closed"));

    // Repeating offline is a no-op
    let (marked_again, notes_again) = store.mark_offline("alice", None, "again").unwrap();
    assert!(!marked_again);
    assert!(notes_again.is_empty());

    // Now test crash detection via stale reaper: bob collaborates with charlie, then bob goes stale
    let msg2 = store
        .send_message(&send_req("bob", "charlie", "take over"))
        .unwrap()
        .message;
    store.set_last_seen_ms("bob", now_ms() - 300_000).unwrap();

    let reaped = store.reap_stale_agents().unwrap();
    assert_eq!(reaped.len(), 1);
    assert_eq!(reaped[0].to, "charlie");
    assert_eq!(reaped[0].thread_id, msg2.thread_id);
    assert!(reaped[0].body.contains("bob"));
    assert!(reaped[0].body.contains("heartbeat timeout"));
}
