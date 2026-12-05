use std::process::{Command, Stdio};
use std::time::Duration;
use owlyd::api;
use futures_util::StreamExt;

#[tokio::test(flavor = "multi_thread")]
async fn peer_connections_share_radio_and_release_on_disconnect() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("peer.sock");
    let mut child = Command::new(env!("CARGO_BIN_EXE_owlyd"))
        .args(["--fake", dir.path().to_str().unwrap(), "--socket", socket.to_str().unwrap()])
        .stderr(Stdio::inherit()).spawn().unwrap();
    for _ in 0..200 {
        if socket.exists() { break; }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let address = format!("p2p:{}", socket.display());
    let a = api::connect(Some(&address)).await.unwrap();
    let b = api::connect(Some(&address)).await.unwrap();
    let first = api::radio(&a).await.unwrap();
    let second = api::radio(&b).await.unwrap();
    assert_eq!(first.current_state().await.unwrap(), "idle");
    let mut signals = second.receive_radio_state().await.unwrap();
    let (lease, _) = first.acquire(0).await.unwrap();
    let signal = tokio::time::timeout(Duration::from_secs(2), signals.next()).await.unwrap().unwrap();
    assert_eq!(signal.args().unwrap().state, "starting");
    assert_eq!(second.current_state().await.unwrap(), "up");
    assert!(second.release(lease).await.is_err());
    drop(first);
    a.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if second.current_state().await.unwrap() == "idle" { break; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
}
