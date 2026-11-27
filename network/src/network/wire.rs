use anyhow::Result;
use bytes::BytesMut;
use futures_util::sink::SinkExt;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::codec::{FramedWrite, LengthDelimitedCodec};

use crate::network::config::NetworkConfig;
use crate::network::connection::Connection;
use crate::types::{Direction, Request, Response, Version};

pub(crate) fn make_codec(config: &NetworkConfig) -> LengthDelimitedCodec {
    let mut builder = LengthDelimitedCodec::builder();

    builder.max_frame_length(config.max_frame_size.0 as usize);

    builder.length_field_length(4).big_endian().new_codec()
}

pub(crate) async fn handshake(connection: &Connection) -> Result<(), HandshakeError> {
    match connection.origin() {
        Direction::Inbound => {
            let mut send_stream = connection
                .open_uni()
                .await
                .map_err(HandshakeError::ConnectionFailed)?;

            send_version(&mut send_stream, Version::V1)
                .await
                .map_err(HandshakeError::WireError)?;

            // Finish the stream (ignore double-finish error)
            _ = send_stream.finish();

            match send_stream.stopped().await {
                Ok(_) => Ok(()),
                Err(quinn::StoppedError::ConnectionLost(e)) => {
                    Err(HandshakeError::ConnectionFailed(e))
                }
                Err(quinn::StoppedError::ZeroRttRejected) => {
                    Err(HandshakeError::WireError(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        WireError::ZeroRttRejected,
                    )))
                }
            }
        }
        Direction::Outbound => {
            let mut recv_stream = connection
                .accept_uni()
                .await
                .map_err(HandshakeError::ConnectionFailed)?;

            match recv_version(&mut recv_stream).await {
                Ok(_) => Ok(()),
                Err(e) => Err(HandshakeError::WireError(e)),
            }
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub(crate) enum HandshakeError {
    #[error(transparent)]
    ConnectionFailed(quinn::ConnectionError),
    #[error("wire error")]
    WireError(#[source] std::io::Error),
}

pub(crate) async fn send_request<T: AsyncWrite + Unpin>(
    send_stream: &mut FramedWrite<T, LengthDelimitedCodec>,
    request: Request,
) -> std::io::Result<()> {
    send_version(send_stream.get_mut(), request.version).await?;
    send_stream.send(request.body).await
}

pub(crate) async fn recv_request<T: AsyncRead + Unpin>(
    recv_stream: &mut T,
    max_frame_size: usize,
) -> std::io::Result<Request> {
    let (version, body) = recv_frame(recv_stream, max_frame_size).await?;
    Ok(Request { version, body })
}

async fn recv_frame<T: AsyncRead + Unpin>(
    recv_stream: &mut T,
    max_frame_size: usize,
) -> std::io::Result<(Version, bytes::Bytes)> {
    let version = recv_version(recv_stream).await?;
    let frame_size = recv_stream.read_u32().await? as usize;
    if frame_size > max_frame_size {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            WireError::FrameTooLarge,
        ));
    }

    // Do not reserve the advertised length: the sender may never send the body.
    let mut body = BytesMut::new();
    recv_body(recv_stream, frame_size, &mut body).await?;
    Ok((version, body.freeze()))
}

async fn recv_body<T: AsyncRead + Unpin>(
    recv_stream: &mut T,
    frame_size: usize,
    body: &mut BytesMut,
) -> std::io::Result<()> {
    let mut chunk = [0u8; 8192];
    while body.len() < frame_size {
        let remaining = frame_size - body.len();
        let chunk_len = remaining.min(chunk.len());
        let read = recv_stream.read(&mut chunk[..chunk_len]).await?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                WireError::UnexpectedEof,
            ));
        }
        body.extend_from_slice(&chunk[..read]);
    }
    Ok(())
}

pub(crate) async fn send_response<T: AsyncWrite + Unpin>(
    send_stream: &mut FramedWrite<T, LengthDelimitedCodec>,
    response: Response,
) -> std::io::Result<()> {
    send_version(send_stream.get_mut(), response.version).await?;
    send_stream.send(response.body).await
}

pub(crate) async fn recv_response<T: AsyncRead + Unpin>(
    recv_stream: &mut T,
    max_frame_size: usize,
) -> std::io::Result<Response> {
    let (version, body) = recv_frame(recv_stream, max_frame_size).await?;
    Ok(Response { version, body })
}

async fn send_version<T: AsyncWrite + Unpin>(
    send_stream: &mut T,
    version: Version,
) -> std::io::Result<()> {
    let mut buffer: [u8; 8] = [0; 8];
    buffer[0..=4].copy_from_slice(MAGIC);
    buffer[5..=6].copy_from_slice(&version.to_u16().to_be_bytes());
    send_stream.write_all(&buffer).await
}

async fn recv_version<T: AsyncRead + Unpin>(recv_stream: &mut T) -> std::io::Result<Version> {
    let mut buffer: [u8; 8] = [0; 8];
    recv_stream.read_exact(&mut buffer).await?;

    if &buffer[0..=4] != MAGIC || buffer[7] != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            WireError::InvalidHeader,
        ));
    }

    match Version::try_from_u16(u16::from_be_bytes([buffer[5], buffer[6]])) {
        Some(version) => Ok(version),
        None => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            WireError::InvalidVersion,
        )),
    }
}

const MAGIC: &[u8; 5] = b"tycho";

#[derive(Clone, Copy, Debug, thiserror::Error)]
enum WireError {
    #[error("invalid header")]
    InvalidHeader,
    #[error("invalid version")]
    InvalidVersion,
    #[error("unexpected eof")]
    UnexpectedEof,
    #[error("frame too large")]
    FrameTooLarge,
    #[error("0-rtt rejected")]
    ZeroRttRejected,
}

#[cfg(test)]
mod audit_tests {
    use super::*;

    #[tokio::test]
    async fn incomplete_body_does_not_reserve_advertised_size() {
        let (sender, mut receiver) = tokio::io::duplex(32);
        let mut body = BytesMut::new();
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            recv_body(&mut receiver, 8 * 1024 * 1024, &mut body),
        )
        .await;
        assert!(result.is_err());
        assert!(body.capacity() < 8192, "capacity={}", body.capacity());
        drop(sender);
    }

    #[tokio::test]
    async fn request_frame_limit_and_body_round_trip() {
        use tokio::io::AsyncWriteExt;

        let (mut sender, mut receiver) = tokio::io::duplex(64);
        sender.write_all(b"tycho\0\x01\0").await.unwrap();
        sender.write_all(&4u32.to_be_bytes()).await.unwrap();
        sender.write_all(b"body").await.unwrap();
        let request = recv_request(&mut receiver, 4).await.unwrap();
        assert_eq!(request.body.as_ref(), b"body");

        sender.write_all(b"tycho\0\x01\0").await.unwrap();
        sender.write_all(&5u32.to_be_bytes()).await.unwrap();
        let error = match recv_request(&mut receiver, 4).await {
            Ok(_) => panic!("oversized frame was accepted"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);

        sender.write_all(b"tycho\0\x01\0").await.unwrap();
        sender.write_all(&4u32.to_be_bytes()).await.unwrap();
        sender.write_all(b"body").await.unwrap();
        let response = recv_response(&mut receiver, 4).await.unwrap();
        assert_eq!(response.body.as_ref(), b"body");
    }

    #[tokio::test]
    async fn large_request_and_response_round_trip_with_existing_wire_header() {
        use tokio::io::AsyncWriteExt;

        let body = vec![3u8; 1024 * 1024];
        let (mut sender, mut receiver) = tokio::io::duplex(8192);
        let payload = body.clone();
        let writer = tokio::spawn(async move {
            sender.write_all(b"tycho\0\x01\0").await.unwrap();
            sender
                .write_all(&(payload.len() as u32).to_be_bytes())
                .await
                .unwrap();
            sender.write_all(&payload).await.unwrap();
        });
        let request = recv_request(&mut receiver, body.len()).await.unwrap();
        writer.await.unwrap();
        assert_eq!(request.body.as_ref(), body);

        let (mut sender, mut receiver) = tokio::io::duplex(8192);
        let payload = body.clone();
        let writer = tokio::spawn(async move {
            sender.write_all(b"tycho\0\x01\0").await.unwrap();
            sender
                .write_all(&(payload.len() as u32).to_be_bytes())
                .await
                .unwrap();
            sender.write_all(&payload).await.unwrap();
        });
        let response = recv_response(&mut receiver, body.len()).await.unwrap();
        writer.await.unwrap();
        assert_eq!(response.body.as_ref(), body);
    }
}
