//! Framing: TCP delivers a stream of bytes, this turns it into whole frames.

use crate::frame::Frame;
use bytes::{Buf, BytesMut};
use std::io::{Error, ErrorKind};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout, timeout_at};

/// Without a cap, one peer could fill memory by never finishing its frame.
const MAX_FRAME: usize = 1024 * 1024;

/// Frames above this size need one of the `LARGE_SLOTS`, so a thousand connections
/// cannot all hold a megabyte at once.
const LARGE: usize = 64 * 1024;
static LARGE_SLOTS: Semaphore = Semaphore::const_new(32);

/// How long a peer may take to finish sending a frame it started, or to accept one.
/// This is also what frees a slot held by a peer that stopped.
const PATIENCE: Duration = Duration::from_secs(10);

pub struct Connection {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Connection {
            stream,
            buffer: BytesMut::with_capacity(4096),
        }
    }

    /// Returns the next frame, or `None` once the peer has closed cleanly.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>, Error> {
        let mut deadline = None;
        let mut slot = None;
        // shortcut: re-parses from the start after each read, fine up to MAX_FRAME; keep the parser position if that grows.
        loop {
            if let Some((frame, len)) = Frame::parse(&self.buffer)? {
                if len > MAX_FRAME {
                    return Err(too_large());
                }
                self.buffer.advance(len);
                if len > LARGE {
                    // A fresh buffer, or an idle connection would keep the big one.
                    self.buffer = BytesMut::from(&self.buffer[..]);
                }
                return Ok(Some(frame));
            }
            if self.buffer.len() > MAX_FRAME {
                return Err(too_large());
            }
            let started = !self.buffer.is_empty();
            let read = async {
                if self.buffer.len() > LARGE && slot.is_none() {
                    slot = LARGE_SLOTS.acquire().await.ok();
                }
                self.stream.read_buf(&mut self.buffer).await
            };
            // Waiting between frames is normal and has no limit. Stopping inside one is not.
            let count = if started {
                let deadline = *deadline.get_or_insert_with(|| Instant::now() + PATIENCE);
                timeout_at(deadline, read).await.map_err(|_| stalled())??
            } else {
                read.await?
            };
            if count == 0 {
                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err(ErrorKind::UnexpectedEof.into())
                };
            }
        }
    }

    pub async fn write_frame(&mut self, frame: &Frame) -> Result<(), Error> {
        let write = async {
            let _slot = match frame {
                Frame::Bulk(data) if data.len() > LARGE => LARGE_SLOTS.acquire().await.ok(),
                _ => None,
            };
            let mut out = Vec::new();
            frame.encode(&mut out);
            self.stream.write_all(&out).await
        };
        timeout(PATIENCE, write).await.map_err(|_| stalled())?
    }
}

fn too_large() -> Error {
    Error::new(ErrorKind::InvalidData, "frame too large")
}

fn stalled() -> Error {
    Error::new(ErrorKind::TimedOut, "peer stopped in the middle of a frame")
}
