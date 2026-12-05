//! strata: the client's encoding (client_encoding). Postgres converts the text of the messages a
//! client sends (pq_getmsgstring) to the server's encoding and the text of those it sends
//! (pq_sendstring) to the client's; the server here keeps UTF-8.

use std::borrow::Cow;
use std::fmt::Debug;

use bytes::{BufMut, BytesMut};

use crate::error::ErrorInfo;

/// What a conversion refuses: Postgres's SQLSTATE and message (22021, 22P05).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodingError {
    pub code: String,
    pub message: String,
}

impl From<EncodingError> for ErrorInfo {
    fn from(e: EncodingError) -> Self {
        ErrorInfo::new("ERROR".to_owned(), e.code, e.message)
    }
}

/// The conversions of a client encoding.
pub trait ClientEncoding: Send + Sync + Debug {
    /// The client's bytes as UTF-8.
    fn to_server<'a>(&self, bytes: &'a [u8]) -> Result<Cow<'a, str>, EncodingError>;

    /// `text` in the client's encoding.
    fn to_client<'a>(&self, text: &'a str) -> Result<Cow<'a, [u8]>, EncodingError>;
}

/// A cstring the client sent, converted; `buf` advanced past its NUL. None without one.
pub(crate) fn get_cstring(
    buf: &mut BytesMut,
    encoding: &dyn ClientEncoding,
) -> Option<Result<String, EncodingError>> {
    let end = buf.iter().position(|&b| b == 0)?;
    let bytes = buf.split_to(end + 1);
    Some(encoding.to_server(&bytes[..end]).map(Cow::into_owned))
}

/// Rewrites the backend message in `frame` (type byte, length, body) whose text Postgres sends in
/// the client's encoding: ErrorResponse, NoticeResponse, ParameterStatus, RowDescription's names,
/// CommandComplete, NotificationResponse. Other messages are left as they are: a DataRow's values
/// are converted where their format is known, and COPY's data in COPY's encoding.
pub(crate) fn to_client(
    frame: &[u8],
    encoding: &dyn ClientEncoding,
) -> Result<Option<BytesMut>, EncodingError> {
    let (kind, body) = (frame[0], &frame[5..]);
    if !matches!(kind, b'E' | b'N' | b'S' | b'T' | b'C' | b'A') || body.is_ascii() {
        return Ok(None);
    }
    let mut out = BytesMut::with_capacity(frame.len() + 8);
    out.put_u8(kind);
    out.put_i32(0);
    let mut rest = body;
    let cstring = |rest: &mut &[u8], out: &mut BytesMut| -> Result<(), EncodingError> {
        let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
        let text = String::from_utf8_lossy(&rest[..end]);
        out.put_slice(&encoding.to_client(&text)?);
        out.put_u8(0);
        *rest = &rest[(end + 1).min(rest.len())..];
        Ok(())
    };
    match kind {
        b'E' | b'N' => {
            while let Some((&code, after)) = rest.split_first() {
                out.put_u8(code);
                if code == 0 {
                    break;
                }
                rest = after;
                cstring(&mut rest, &mut out)?;
            }
        }
        b'S' => {
            cstring(&mut rest, &mut out)?;
            cstring(&mut rest, &mut out)?;
        }
        b'C' => cstring(&mut rest, &mut out)?,
        b'A' => {
            out.put_slice(&rest[..4]);
            rest = &rest[4..];
            cstring(&mut rest, &mut out)?;
            cstring(&mut rest, &mut out)?;
        }
        _ => {
            let count = u16::from_be_bytes([rest[0], rest[1]]);
            out.put_slice(&rest[..2]);
            rest = &rest[2..];
            for _ in 0..count {
                cstring(&mut rest, &mut out)?;
                out.put_slice(&rest[..18]);
                rest = &rest[18..];
            }
        }
    }
    let length = (out.len() - 1) as i32;
    out[1..5].copy_from_slice(&length.to_be_bytes());
    Ok(Some(out))
}
