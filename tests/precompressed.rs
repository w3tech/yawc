#![cfg(not(target_arch = "wasm32"))]

use futures::{SinkExt, StreamExt};
use tokio::io::{duplex, DuplexStream};
use yawc::{Frame, OpCode, Options, Role, WebSocket, WebSocketError};

const NO_TAKEOVER: &str =
    "permessage-deflate; server_no_context_takeover; client_no_context_takeover";

fn pair(server_extensions: Option<&str>) -> (WebSocket<DuplexStream>, WebSocket<DuplexStream>) {
    let (server, client) = duplex(128 * 1024);
    let options = Options::default().with_low_latency_compression();
    let server = WebSocket::from_stream_with_extensions(
        server,
        Role::Server,
        server_extensions,
        options.clone(),
    )
    .unwrap();
    let client =
        WebSocket::from_stream_with_extensions(client, Role::Client, server_extensions, options)
            .unwrap();
    (server, client)
}

#[tokio::test]
async fn a_message_compressed_once_reaches_every_connection() {
    let message = r#"{"seq":1,"txs":["0xabc","0xdef"],"note":"aaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#;
    let (mut a, mut a_client) = pair(Some(NO_TAKEOVER));
    let (mut b, mut b_client) = pair(Some(NO_TAKEOVER));

    let shared = a
        .shared_compression()
        .expect("no context takeover is shareable");
    assert_eq!(b.shared_compression(), Some(shared));
    let bytes = shared.compress(message.as_bytes()).unwrap();
    assert!(bytes.len() < message.len());

    for (server, client) in [(&mut a, &mut a_client), (&mut b, &mut b_client)] {
        server
            .send(Frame::precompressed_text(bytes.clone()))
            .await
            .unwrap();
        let frame = client.next().await.unwrap();
        assert_eq!(frame.opcode(), OpCode::Text);
        assert_eq!(frame.payload().as_ref(), message.as_bytes());
    }
}

#[tokio::test]
async fn compressing_once_gives_what_the_connection_would_send() {
    // The receiver can't tell a shared message from one the connection compressed itself.
    let message = vec![b'x'; 4096];
    let (mut server, mut client) = pair(Some(NO_TAKEOVER));
    let shared = server.shared_compression().unwrap();
    server.send(Frame::text(message.clone())).await.unwrap();
    server
        .send(Frame::precompressed_text(
            shared.compress(&message).unwrap(),
        ))
        .await
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            client.next().await.unwrap().payload().as_ref(),
            &message[..]
        );
    }
}

#[tokio::test]
async fn context_takeover_is_not_shareable() {
    let (server, _client) = pair(Some("permessage-deflate"));
    assert_eq!(server.shared_compression(), None);
}

#[tokio::test]
async fn a_precompressed_frame_needs_negotiated_compression() {
    let (mut server, _client) = pair(None);
    assert_eq!(server.shared_compression(), None);
    let err = server
        .send(Frame::precompressed_text(&b"\x02\x00"[..]))
        .await;
    assert!(matches!(err, Err(WebSocketError::CompressionNotSupported)));
}
