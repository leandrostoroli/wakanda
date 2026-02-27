//! Length-prefixed JSON transport for the agent protocol over vsock.
//!
//! Messages are framed as: `[4-byte big-endian length][JSON payload]`.
//! This is more robust than newline-delimited framing for binary-safe
//! transport over virtio-vsock (AF_VSOCK).
//!
//! This module provides a codec-agnostic transport layer that can work
//! over any `AsyncRead + AsyncWrite` stream (vsock, TCP, Unix socket, etc).

use std::sync::Arc;

use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;
use tracing::{trace, warn};

use crate::protocol::types::{
    JsonRpcErrorResponse, JsonRpcMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse,
};

/// Maximum message size: 16 MiB. Prevents OOM from malformed length prefixes.
const MAX_MESSAGE_SIZE: u32 = 16 * 1024 * 1024;

/// Errors that can occur in the transport layer.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON serialization error: {0}")]
    Serialize(#[from] serde_json::Error),

    #[error("connection closed")]
    ConnectionClosed,

    #[error("message too large: {0} bytes (max {MAX_MESSAGE_SIZE})")]
    MessageTooLarge(u32),
}

/// Reads length-prefixed JSON messages from an async reader.
///
/// Each message is framed as `[4-byte big-endian length][JSON payload]`.
/// Invalid messages are logged and skipped rather than causing the reader to fail.
pub struct MessageReader<R> {
    reader: R,
    buf: Vec<u8>,
}

impl<R: AsyncRead + Unpin + Send> MessageReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            buf: Vec::with_capacity(4096),
        }
    }

    /// Read the next JSON-RPC message from the stream.
    /// Returns `None` when the connection is closed.
    pub async fn next_message(&mut self) -> Result<Option<JsonRpcMessage>, TransportError> {
        loop {
            // Read 4-byte length prefix
            let mut len_buf = [0u8; 4];
            match self.reader.read_exact(&mut len_buf).await {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(None); // EOF — clean close
                }
                Err(e) => return Err(TransportError::Io(e)),
            }

            let len = u32::from_be_bytes(len_buf);

            if len == 0 {
                continue; // Skip zero-length frames
            }

            if len > MAX_MESSAGE_SIZE {
                return Err(TransportError::MessageTooLarge(len));
            }

            // Read the JSON payload
            self.buf.resize(len as usize, 0);
            self.reader.read_exact(&mut self.buf).await.map_err(|e| {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    TransportError::ConnectionClosed
                } else {
                    TransportError::Io(e)
                }
            })?;

            let payload = match std::str::from_utf8(&self.buf) {
                Ok(s) => s,
                Err(e) => {
                    warn!(error = %e, "skipping non-UTF-8 message");
                    continue;
                }
            };

            match serde_json::from_str::<JsonRpcMessage>(payload) {
                Ok(msg) => {
                    trace!(len, "received message");
                    return Ok(Some(msg));
                }
                Err(e) => {
                    warn!(error = %e, "skipping malformed JSON-RPC message");
                    continue;
                }
            }
        }
    }
}

/// Writes length-prefixed JSON messages to an async writer.
///
/// Thread-safe via an internal mutex, allowing multiple tasks to send
/// messages concurrently.
pub struct MessageWriter<W> {
    writer: Arc<Mutex<W>>,
}

impl<W: AsyncWrite + Unpin + Send> MessageWriter<W> {
    pub fn new(writer: W) -> Self {
        Self {
            writer: Arc::new(Mutex::new(writer)),
        }
    }

    /// Send a JSON-RPC request.
    pub async fn send_request(&self, request: &JsonRpcRequest) -> Result<(), TransportError> {
        self.send_raw(request).await
    }

    /// Send a JSON-RPC success response.
    pub async fn send_response(&self, response: &JsonRpcResponse) -> Result<(), TransportError> {
        self.send_raw(response).await
    }

    /// Send a JSON-RPC error response.
    pub async fn send_error(&self, error: &JsonRpcErrorResponse) -> Result<(), TransportError> {
        self.send_raw(error).await
    }

    /// Send a JSON-RPC notification (no id, no response expected).
    pub async fn send_notification(
        &self,
        notification: &JsonRpcNotification,
    ) -> Result<(), TransportError> {
        self.send_raw(notification).await
    }

    /// Send any serializable value as a length-prefixed JSON message.
    async fn send_raw<T: Serialize>(&self, value: &T) -> Result<(), TransportError> {
        let json = serde_json::to_vec(value)?;
        let len = json.len() as u32;

        trace!(len, "sending message");

        let mut writer = self.writer.lock().await;
        writer.write_all(&len.to_be_bytes()).await?;
        writer.write_all(&json).await?;
        writer.flush().await?;
        Ok(())
    }
}

impl<W> Clone for MessageWriter<W> {
    fn clone(&self) -> Self {
        Self {
            writer: Arc::clone(&self.writer),
        }
    }
}

/// A bidirectional JSON-RPC transport combining a reader and writer.
///
/// Used to establish communication over a vsock connection. The reader
/// and writer can be split and used independently (e.g., reader in a
/// receive loop, writer passed to handlers for sending responses).
pub struct Transport<R, W> {
    pub reader: MessageReader<R>,
    pub writer: MessageWriter<W>,
}

impl<R: AsyncRead + Unpin + Send, W: AsyncWrite + Unpin + Send> Transport<R, W> {
    pub fn new(reader: R, writer: W) -> Self {
        Self {
            reader: MessageReader::new(reader),
            writer: MessageWriter::new(writer),
        }
    }

    /// Split the transport into its reader and writer halves.
    pub fn split(self) -> (MessageReader<R>, MessageWriter<W>) {
        (self.reader, self.writer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::types::*;
    use serde_json::json;
    use tokio::io::duplex;

    #[tokio::test]
    async fn roundtrip_request_response() {
        let (client_stream, server_stream) = duplex(4096);
        let (client_read, client_write) = tokio::io::split(client_stream);
        let (server_read, server_write) = tokio::io::split(server_stream);

        let client_writer = MessageWriter::new(client_write);
        let mut server_reader = MessageReader::new(server_read);
        let server_writer = MessageWriter::new(server_write);
        let mut client_reader = MessageReader::new(client_read);

        // Client sends a request
        let req = JsonRpcRequest::new(
            RequestId::Number(1),
            "agent.ping",
            None,
        );
        client_writer.send_request(&req).await.unwrap();

        // Server reads the request
        let msg = server_reader.next_message().await.unwrap().unwrap();
        match msg {
            JsonRpcMessage::Request(r) => {
                assert_eq!(r.method, "agent.ping");
                assert_eq!(r.id, RequestId::Number(1));
            }
            _ => panic!("expected request"),
        }

        // Server sends a response
        let resp = JsonRpcResponse::success(RequestId::Number(1), json!({"version": "0.1.0"}));
        server_writer.send_response(&resp).await.unwrap();

        // Client reads the response
        let msg = client_reader.next_message().await.unwrap().unwrap();
        match msg {
            JsonRpcMessage::Response(r) => {
                assert_eq!(r.id, RequestId::Number(1));
            }
            _ => panic!("expected response"),
        }
    }

    #[tokio::test]
    async fn notification_no_id() {
        let (client_stream, server_stream) = duplex(4096);
        let (_, client_write) = tokio::io::split(client_stream);
        let (server_read, _) = tokio::io::split(server_stream);

        let writer = MessageWriter::new(client_write);
        let mut reader = MessageReader::new(server_read);

        let notif = JsonRpcNotification::new("exec.output", Some(json!({"seq": 0})));
        writer.send_notification(&notif).await.unwrap();

        let msg = reader.next_message().await.unwrap().unwrap();
        match msg {
            JsonRpcMessage::Notification(n) => {
                assert_eq!(n.method, "exec.output");
            }
            _ => panic!("expected notification"),
        }
    }

    #[tokio::test]
    async fn eof_returns_none() {
        let (client_stream, _server_stream) = duplex(4096);
        let (client_read, _) = tokio::io::split(client_stream);
        let mut reader = MessageReader::new(client_read);

        // Drop the other end to cause EOF
        drop(_server_stream);

        let msg = reader.next_message().await.unwrap();
        assert!(msg.is_none());
    }

    #[tokio::test]
    async fn malformed_json_is_skipped() {
        let (client_stream, server_stream) = duplex(8192);
        let (_, mut client_write) = tokio::io::split(client_stream);
        let (server_read, _) = tokio::io::split(server_stream);

        // Write a bad frame: length-prefixed invalid JSON
        let bad_payload = b"not valid json";
        let bad_len = (bad_payload.len() as u32).to_be_bytes();
        client_write.write_all(&bad_len).await.unwrap();
        client_write.write_all(bad_payload).await.unwrap();

        // Then a valid request
        let req = JsonRpcRequest::new(RequestId::Number(1), "agent.ping", None);
        let json = serde_json::to_vec(&req).unwrap();
        let len = (json.len() as u32).to_be_bytes();
        client_write.write_all(&len).await.unwrap();
        client_write.write_all(&json).await.unwrap();
        client_write.flush().await.unwrap();
        drop(client_write);

        let mut reader = MessageReader::new(server_read);
        // The bad frame is skipped; we get the valid request
        let msg = reader.next_message().await.unwrap().unwrap();
        match msg {
            JsonRpcMessage::Request(r) => assert_eq!(r.method, "agent.ping"),
            _ => panic!("expected request"),
        }
    }

    #[tokio::test]
    async fn rejects_oversized_message() {
        let (client_stream, server_stream) = duplex(4096);
        let (_, mut client_write) = tokio::io::split(client_stream);
        let (server_read, _) = tokio::io::split(server_stream);

        // Write a length prefix that exceeds the max
        let huge_len = (MAX_MESSAGE_SIZE + 1).to_be_bytes();
        client_write.write_all(&huge_len).await.unwrap();

        let mut reader = MessageReader::new(server_read);
        let result = reader.next_message().await;
        assert!(matches!(result, Err(TransportError::MessageTooLarge(_))));
    }

    #[tokio::test]
    async fn concurrent_writers() {
        let (client_stream, server_stream) = duplex(65536);
        let (_, client_write) = tokio::io::split(client_stream);
        let (server_read, _) = tokio::io::split(server_stream);

        let writer = MessageWriter::new(client_write);
        let mut reader = MessageReader::new(server_read);

        // Spawn multiple writers concurrently
        let mut handles = Vec::new();
        for i in 0..10 {
            let w = writer.clone();
            handles.push(tokio::spawn(async move {
                let req = JsonRpcRequest::new(
                    RequestId::Number(i),
                    "agent.ping",
                    None,
                );
                w.send_request(&req).await.unwrap();
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        // Ensure we can read all 10 messages
        let mut count = 0;
        // Drop the writer so the reader eventually sees EOF
        drop(writer);
        loop {
            match reader.next_message().await.unwrap() {
                Some(_) => count += 1,
                None => break,
            }
        }
        assert_eq!(count, 10);
    }
}
