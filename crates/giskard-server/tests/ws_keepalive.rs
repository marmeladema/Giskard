//! The server pings every browser WebSocket (`[websocket] keepalive_seconds`) so that idle
//! connection timeouts in the proxies and NATs between them never see a silent socket.

use std::time::Duration;

use futures_util::StreamExt;
use giskard_persist::config::WebSocketConfig;
use giskard_testenv::TestServer;
use giskard_testenv::fake::{self, FakeHarness};
use giskard_testenv::ws::TestWs;
use tokio_tungstenite::tungstenite::Message;

async fn socket_with_keepalive(keepalive_seconds: u64) -> (TestServer, TestWs) {
    let server = TestServer::builder(fake::factory(FakeHarness::new(())))
        .websocket(WebSocketConfig { keepalive_seconds })
        .start()
        .await;
    let ws = server.ws().await;
    (server, ws)
}

#[tokio::test]
async fn an_idle_socket_is_pinged_repeatedly() {
    let (_server, mut ws) = socket_with_keepalive(1).await;

    // The client sends nothing; the bootstrap's text frames are skipped. tungstenite answers each
    // ping with a pong while it reads, as a browser does.
    let mut pings = 0;
    tokio::time::timeout(Duration::from_secs(5), async {
        while pings < 2 {
            match ws.next().await {
                Some(Ok(Message::Ping(_))) => pings += 1,
                Some(Ok(_)) => {}
                other => panic!("socket ended before two pings: {other:?}"),
            }
        }
    })
    .await
    .expect("two keepalive pings within five seconds");
}

#[tokio::test]
async fn keepalive_turned_off_sends_no_pings() {
    let (_server, mut ws) = socket_with_keepalive(0).await;

    // The bootstrap's text frames arrive, then nothing, and the socket stays open.
    let _ = tokio::time::timeout(Duration::from_millis(1500), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Ping(_))) => panic!("a ping was sent with keepalive off"),
                Some(Ok(_)) => {}
                other => panic!("socket ended: {other:?}"),
            }
        }
    })
    .await;
}
