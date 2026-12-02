//! A thread whose turns are still in the format 1 flat layout is listed from its record, and
//! refused when opened, with instructions to run `giskard-admin migrate-storage`. Nothing about it
//! is read beyond its record, migrated, or started.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::SinkExt;
use giskard_core::HarnessError;
use giskard_core::ids::ThreadId;
use giskard_proto::{ClientMessage, ServerMessage};
use giskard_testenv::{TestServer, factory, fixtures, ws};

#[tokio::test]
async fn a_format1_thread_is_listed_and_refused_when_opened() {
    let harnesses = Arc::new(AtomicUsize::new(0));
    let counted = harnesses.clone();
    let server = TestServer::spawn(factory::from_fn(move |_, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Err(HarnessError::Spawn("no harness in this test".into()))
    }))
    .await;
    let project = server.create_project("proj").await;
    let pid = project.id;
    let tid = ThreadId::new();
    let model = fixtures::fake_native_model();
    let turn = fixtures::completed_turn("hello", model.clone());
    let (turn_id, item_id) = (turn.id, turn.items[0].id);
    fixtures::persist_format1_thread(server.store(), pid, tid, model, &[turn]).await;
    let threads_dir = server.store().threads_dir(pid);
    let history = std::fs::read(threads_dir.join(format!("{tid}.jsonl"))).unwrap();

    let listed: serde_json::Value = server
        .client
        .get(server.url(&format!("/api/projects/{pid}/threads")))
        .header("cookie", &server.cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ids: Vec<&str> = listed["threads"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|thread| thread["id"].as_str())
        .collect();
    assert_eq!(ids, vec![tid.to_string().as_str()], "{listed}");

    let response = server
        .client
        .post(server.url(&format!("/api/projects/{pid}/threads")))
        .header("cookie", &server.cookie)
        .json(&serde_json::json!({ "thread_id": tid }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    let message = response.text().await.unwrap();
    assert!(
        message.contains("old flat format")
            && message.contains("Stop giskard-server")
            && message.contains("giskard-admin migrate-storage"),
        "{message}"
    );

    // A socket that subscribes without the HTTP open first is refused the same way, before a
    // harness starts, rather than meeting the refusal only once the thread is loaded.
    let mut socket = server.ws().await;
    socket
        .send(ws::text(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        }))
        .await
        .unwrap();
    let error = ws::recv_until(&mut socket, |message| match message {
        ServerMessage::Error { error } => Some(error),
        _ => None,
    })
    .await
    .expect("the subscribe is refused");
    assert_eq!(error.code, "thread_needs_migration", "{error:?}");
    assert!(
        error.message.contains("giskard-admin migrate-storage"),
        "{error:?}"
    );

    // A route that reads one of its turns answers the same 409, not a server error.
    let item = server
        .client
        .get(server.url(&format!(
            "/api/projects/{pid}/threads/{tid}/turns/{turn_id}/items/{item_id}"
        )))
        .header("cookie", &server.cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(item.status(), 409);

    assert_eq!(
        harnesses.load(Ordering::SeqCst),
        0,
        "a refused thread starts no harness"
    );
    assert_eq!(
        std::fs::read(threads_dir.join(format!("{tid}.jsonl"))).unwrap(),
        history,
        "its turns are untouched"
    );
    assert!(
        !threads_dir.join(tid.to_string()).exists(),
        "nothing migrated it"
    );
}
