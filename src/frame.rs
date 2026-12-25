//! RESP, the Redis wire format. Every message is one frame, and its first byte says which kind.

use bytes::Bytes;
use std::io::{Error, ErrorKind};

/// Nested arrays recurse, so a hostile peer could otherwise overflow the stack.
const MAX_DEPTH: usize = 8;

#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Bytes),
    Null,
    Array(Vec<Frame>),
}

impl Frame {
    /// Builds a command such as `SET foo bar`: an array of bulk strings.
    pub fn command(parts: &[&[u8]]) -> Frame {
        Frame::Array(
            parts
                .iter()
                .map(|p| Frame::Bulk(Bytes::copy_from_slice(p)))
                .collect(),
        )
    }

    /// Reads one frame from the front of `buf` and returns it with its length in bytes.
    /// `Ok(None)` means the frame has not fully arrived yet.
    pub fn parse(buf: &[u8]) -> Result<Option<(Frame, usize)>, Error> {
        let mut pos = 0;
        Ok(parse_at(buf, &mut pos, 0)?.map(|frame| (frame, pos)))
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s) => out.extend(format!("+{s}\r\n").bytes()),
            Frame::Error(s) => out.extend(format!("-{s}\r\n").bytes()),
            Frame::Integer(n) => out.extend(format!(":{n}\r\n").bytes()),
            Frame::Null => out.extend(b"$-1\r\n"),
            Frame::Bulk(data) => {
                out.extend(format!("${}\r\n", data.len()).bytes());
                out.extend_from_slice(data);
                out.extend(b"\r\n");
            }
            Frame::Array(items) => {
                out.extend(format!("*{}\r\n", items.len()).bytes());
                items.iter().for_each(|item| item.encode(out));
            }
        }
    }
}

fn parse_at(buf: &[u8], pos: &mut usize, depth: usize) -> Result<Option<Frame>, Error> {
    if depth > MAX_DEPTH {
        return Err(invalid("frame nested too deeply"));
    }
    let Some(line) = line(buf, pos) else {
        return Ok(None);
    };
    let Some((kind, rest)) = line.split_first() else {
        return Err(invalid("empty frame header"));
    };
    let text = std::str::from_utf8(rest).map_err(|_| invalid("header is not UTF-8"))?;

    Ok(Some(match kind {
        b'+' => Frame::Simple(text.into()),
        b'-' => Frame::Error(text.into()),
        b':' => Frame::Integer(number(text)?),
        b'$' if text == "-1" => Frame::Null,
        b'$' => {
            let len: usize = number(text)?;
            let rest = &buf[*pos..];
            // Compare without adding to `len`: it comes from the peer and could overflow.
            if rest.len() < 2 || rest.len() - 2 < len {
                return Ok(None);
            }
            if &rest[len..len + 2] != b"\r\n" {
                return Err(invalid("bulk string does not end in CRLF"));
            }
            *pos += len + 2;
            Frame::Bulk(Bytes::copy_from_slice(&rest[..len]))
        }
        b'*' => {
            let count: usize = number(text)?;
            let mut items = Vec::new(); // not with_capacity: `count` comes from the peer
            for _ in 0..count {
                match parse_at(buf, pos, depth + 1)? {
                    Some(item) => items.push(item),
                    None => return Ok(None),
                }
            }
            Frame::Array(items)
        }
        _ => return Err(invalid("unknown frame type")),
    }))
}

/// Takes the bytes up to the next CRLF and moves `pos` past it.
fn line<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let rest = &buf[*pos..];
    let end = rest.windows(2).position(|w| w == b"\r\n")?;
    *pos += end + 2;
    Some(&rest[..end])
}

fn number<T: std::str::FromStr>(text: &str) -> Result<T, Error> {
    text.parse().map_err(|_| invalid("bad number in frame"))
}

fn invalid(message: &str) -> Error {
    Error::new(ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_waits_for_every_missing_byte() {
        let frame = Frame::Array(vec![
            Frame::Simple("OK".into()),
            Frame::Error("ERR no".into()),
            Frame::Integer(-7),
            Frame::Null,
            Frame::Bulk(Bytes::from_static(b"a\r\nb")),
            Frame::Array(vec![]),
        ]);
        let mut wire = Vec::new();
        frame.encode(&mut wire);
        for cut in 0..wire.len() {
            assert_eq!(Frame::parse(&wire[..cut]).unwrap(), None, "cut at {cut}");
        }
        assert_eq!(Frame::parse(&wire).unwrap(), Some((frame, wire.len())));
    }

    #[test]
    fn rejects_bad_input() {
        for bad in [
            "hello\r\n",
            "\r\n",
            "$x\r\n",
            "$-2\r\n",
            "*-5\r\n",
            "$1\r\nabc\r\n",
        ] {
            assert!(Frame::parse(bad.as_bytes()).is_err(), "{bad:?}");
        }
        assert!(Frame::parse("*1\r\n".repeat(100_000).as_bytes()).is_err());
        let huge = format!("${}\r\nabc\r\n", usize::MAX);
        assert_eq!(Frame::parse(huge.as_bytes()).unwrap(), None);
    }
}
