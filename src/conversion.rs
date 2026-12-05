//! Postgres's conversions between UTF-8 and the encodings COPY's ENCODING names, as its
//! conversion procs make them: conv.c's LocalToUtf and UtfToLocal over the tables of
//! crate::encodings, with wchar.c's mblen and verifychar of each multibyte encoding (Postgres
//! 17.8, whose EUC_CN mblen takes SS2 and SS3 as 3 bytes).

use bytes::{BufMut, BytesMut};

use crate::server::Refusal;

/// One of Postgres's radix trees (pg_mb_radix_tree): for inputs of 1 to 4 bytes, the offset of
/// the first byte's table in `table` and the bounds of each byte. `table` holds little-endian
/// u32s (`wide`) or u16s: offsets of the next byte's tables, and at the last byte the code.
pub struct Tree {
    pub table: &'static [u8],
    pub wide: bool,
    pub levels: [(u32, &'static [(u8, u8)]); 4],
}

impl Tree {
    fn at(&self, i: u32) -> u32 {
        let i = i as usize;
        if self.wide {
            let b = &self.table[4 * i..4 * i + 4];
            u32::from_le_bytes([b[0], b[1], b[2], b[3]])
        } else {
            u32::from(u16::from_le_bytes([
                self.table[2 * i],
                self.table[2 * i + 1],
            ]))
        }
    }

    /// pg_mb_radix_conv: the code of the character `bytes` is, 0 for none.
    fn get(&self, bytes: &[u8]) -> u32 {
        let (root, bounds) = self.levels[bytes.len() - 1];
        if (bytes.iter().zip(bounds)).any(|(&b, &(lower, upper))| b < lower || b > upper) {
            return 0;
        }
        (bytes.iter().zip(bounds)).fold(root, |idx, (&b, &(lower, _))| {
            self.at(u32::from(b) + idx - u32::from(lower))
        })
    }
}

/// A multibyte encoding's conversions: its trees to UTF-8 (by its codes) and from it (by UTF-8's
/// bytes), and its combined characters, one code for two characters: (code, first, second)
/// sorted by code, and (first, second, code) sorted by the two. Codes and characters are their
/// bytes as a big-endian u32, as Postgres's maps hold them.
pub struct Multibyte {
    pub to_utf8: Tree,
    pub from_utf8: Tree,
    pub to_combined: &'static [(u32, u32, u32)],
    pub from_combined: &'static [(u32, u32, u32)],
}

/// How a multibyte encoding's characters are made (wchar.c's mblen and verifychar of it).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Scheme {
    /// SJIS and SHIFT_JIS_2004.
    Sjis,
    /// EUC_JP and EUC_JIS_2004.
    EucJp,
    EucCn,
    EucKr,
    EucTw,
    Johab,
    /// BIG5, GBK and UHC.
    Big5,
    Gb18030,
}

const SS2: u8 = 0x8e;
const SS3: u8 = 0x8f;

impl Scheme {
    fn of(name: &str) -> Self {
        match name {
            "SJIS" | "SHIFT_JIS_2004" => Self::Sjis,
            "EUC_JP" | "EUC_JIS_2004" => Self::EucJp,
            "EUC_CN" => Self::EucCn,
            "EUC_KR" => Self::EucKr,
            "EUC_TW" => Self::EucTw,
            "JOHAB" => Self::Johab,
            "GB18030" => Self::Gb18030,
            _ => Self::Big5,
        }
    }

    /// The length of the character `s` starts with, by its first byte (GB18030: and its second,
    /// which `s` must have when the first is past ASCII).
    fn mblen(self, s: &[u8]) -> usize {
        let c = s[0];
        if c < 0x80 {
            return 1;
        }
        match self {
            Self::Sjis if (0xa1..=0xdf).contains(&c) => 1,
            Self::EucJp | Self::EucKr | Self::Johab if c == SS3 => 3,
            Self::EucCn if c == SS2 || c == SS3 => 3,
            Self::EucTw if c == SS2 => 4,
            Self::EucTw if c == SS3 => 3,
            Self::Gb18030 if (0x30..=0x39).contains(&s[1]) => 4,
            _ => 2,
        }
    }

    /// pg_encoding_mblen_or_incomplete: as `mblen`, or more than there are when the bytes do
    /// not tell.
    fn mblen_or_incomplete(self, s: &[u8]) -> usize {
        if s.is_empty() || (self == Self::Gb18030 && s[0] >= 0x80 && s.len() < 2) {
            return usize::MAX;
        }
        self.mblen(s)
    }

    /// The length of the character `s` starts with, a byte past ASCII, if it is one of the
    /// encoding's whole (verifychar).
    fn verify(self, s: &[u8]) -> Option<usize> {
        let euc = |c: u8| (0xa1..=0xfe).contains(&c);
        let c1 = s[0];
        let l = match self {
            Self::EucJp => match c1 {
                SS2 => {
                    let c2 = *s.get(1)?;
                    (0xa1..=0xdf).contains(&c2).then_some(2)?
                }
                SS3 => (s.len() >= 3 && euc(s[1]) && euc(s[2])).then_some(3)?,
                _ => (s.len() >= 2 && euc(c1) && euc(s[1])).then_some(2)?,
            },
            Self::EucCn | Self::EucKr => (s.len() >= 2 && euc(c1) && euc(s[1])).then_some(2)?,
            Self::EucTw => match c1 {
                SS2 => (s.len() >= 4 && (0xa1..=0xa7).contains(&s[1]) && euc(s[2]) && euc(s[3]))
                    .then_some(4)?,
                SS3 => return None,
                _ => (s.len() >= 2 && euc(s[1])).then_some(2)?,
            },
            Self::Johab => {
                let l = self.mblen(s);
                (s.len() >= l && s[1..l].iter().all(|&c| euc(c))).then_some(l)?
            }
            Self::Sjis => {
                let l = self.mblen(s);
                if l == 1 {
                    return Some(1);
                }
                let head = (0x81..=0x9f).contains(&c1) || (0xe0..=0xfc).contains(&c1);
                let tail = |c: u8| (0x40..=0x7e).contains(&c) || (0x80..=0xfc).contains(&c);
                (s.len() >= 2 && head && tail(s[1])).then_some(2)?
            }
            // pg_encoding_set_invalid's sequence, which Postgres refuses in all of them.
            Self::Big5 => (s.len() >= 2 && s[..2] != [0x8d, b' '] && s[1] != 0).then_some(2)?,
            Self::Gb18030 => {
                let digit = |c: u8| (0x30..=0x39).contains(&c);
                let byte = |c: u8| (0x81..=0xfe).contains(&c);
                if s.len() >= 4 && digit(s[1]) {
                    (byte(c1) && byte(s[2]) && digit(s[3])).then_some(4)?
                } else if s.len() >= 2 && byte(c1) {
                    ((0x40..=0x7e).contains(&s[1]) || (0x80..=0xfe).contains(&s[1])).then_some(2)?
                } else {
                    return None;
                }
            }
        };
        Some(l)
    }
}

/// GB18030's four-byte codes as a linear count (gb_linear), and back (gb_unlinear).
fn gb_linear(gb: u32) -> u32 {
    let [b0, b1, b2, b3] = gb.to_be_bytes().map(u32::from);
    b0 * 12600 + b1 * 1260 + b2 * 10 + b3 - (0x81 * 12600 + 0x30 * 1260 + 0x81 * 10 + 0x30)
}

fn gb_unlinear(lin: u32) -> u32 {
    let r0 = 0x81 + lin / 12600;
    let r1 = 0x30 + (lin / 1260) % 10;
    let r2 = 0x81 + (lin / 10) % 126;
    let r3 = 0x30 + lin % 10;
    (r0 << 24) | (r1 << 16) | (r2 << 8) | r3
}

/// The four-byte GB18030 ranges Postgres converts by arithmetic (from gb-18030-2000.xml): the
/// first character, and the first and last code.
const GB18030_RANGES: [(u32, u32, u32); 13] = [
    (0x0452, 0x8130D330, 0x8136A531),
    (0x2643, 0x8137A839, 0x8138FD38),
    (0x361B, 0x8230A633, 0x8230F237),
    (0x3CE1, 0x8231D438, 0x8232AF32),
    (0x4160, 0x8232C937, 0x8232F837),
    (0x44D7, 0x8233A339, 0x8233C931),
    (0x478E, 0x8233E838, 0x82349638),
    (0x49B8, 0x8234A131, 0x8234E733),
    (0x9FA6, 0x82358F33, 0x8336C738),
    (0xE865, 0x8336D030, 0x84308534),
    (0xFA2A, 0x84309C38, 0x84318537),
    (0xFFE6, 0x8431A234, 0x8431A439),
    (0x10000, 0x90308130, 0xE3329A35),
];

/// The last characters of the same ranges, as conv_utf8_to_18030 bounds them.
const GB18030_LAST: [u32; 13] = [
    0x200F, 0x2E80, 0x3917, 0x4055, 0x4336, 0x464B, 0x4946, 0x4C76, 0xD7FF, 0xF92B, 0xFE2F, 0xFFFF,
    0x10FFFF,
];

/// conv_18030_to_utf8: the character of a code of the ranges, 0 for none.
fn gb18030_char(code: u32) -> u32 {
    (GB18030_RANGES.iter())
        .find(|&&(_, first, last)| (first..=last).contains(&code))
        .map_or(0, |&(c, first, _)| gb_linear(code) - gb_linear(first) + c)
}

/// conv_utf8_to_18030: the code of a character of the ranges, 0 for none.
fn gb18030_code(c: u32) -> u32 {
    (GB18030_RANGES.iter().zip(GB18030_LAST))
        .find(|&(&(first, _, _), last)| (first..=last).contains(&c))
        .map_or(0, |(&(first, code, _), _)| {
            gb_unlinear(c - first + gb_linear(code))
        })
}

/// store_coded_char: a code's bytes, but for zero ones.
fn store(out: &mut BytesMut, code: u32) {
    out.extend(code.to_be_bytes().into_iter().filter(|&b| b != 0));
}

/// The bytes of `bytes` as a big-endian u32, as Postgres's maps key them.
fn word(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0, |w, &b| (w << 8) | u32::from(b))
}

fn utf8_len(b: u8) -> usize {
    match b {
        0..0x80 => 1,
        b if b & 0xe0 == 0xc0 => 2,
        b if b & 0xf0 == 0xe0 => 3,
        _ => 4,
    }
}

/// How Postgres shows bytes in its messages: as many as the character has, of those there are,
/// at most 8.
fn shown(bytes: &[u8], len: usize) -> String {
    let shown: Vec<String> = (bytes.iter().take(len.min(8)))
        .map(|b| format!("0x{b:02x}"))
        .collect();
    shown.join(" ")
}

#[derive(Clone, Copy)]
enum Kind {
    Single(&'static [u16; 128]),
    Multi(&'static Multibyte, Scheme),
}

/// The conversion of an encoding's text to and from UTF-8.
#[derive(Clone, Copy)]
pub struct Conversion {
    name: &'static str,
    kind: Kind,
}

impl Conversion {
    /// The conversion of the encoding Postgres names `name`; None for UTF-8, SQL_ASCII and
    /// MULE_INTERNAL, which have none to and from UTF-8 that strata makes.
    pub fn of(name: &'static str) -> Option<Self> {
        let kind = match crate::encodings::table(name) {
            Some(table) => Kind::Single(table),
            None => {
                let multibyte = crate::encodings::multibyte(name)?;
                Kind::Multi(multibyte, Scheme::of(name))
            }
        };
        Some(Self { name, kind })
    }

    /// Converts as much of the front of `bytes` as is the encoding's characters to UTF-8, after
    /// `out`, as LocalToUtf does without errors; returns how many bytes it took. It stops at a
    /// NUL, at bytes not a whole character, and at one without a character of Unicode.
    pub fn decode(&self, bytes: &[u8], out: &mut BytesMut) -> usize {
        let mut i = 0;
        while let Some(&b) = bytes.get(i) {
            let taken = match b {
                0 => None,
                0x01..0x80 => {
                    out.put_u8(b);
                    Some(1)
                }
                _ => self.char_to_utf8(&bytes[i..], out),
            };
            let Some(taken) = taken else { break };
            i += taken;
        }
        i
    }

    /// The character past ASCII that `s` starts with, after `out`; its length.
    fn char_to_utf8(&self, s: &[u8], out: &mut BytesMut) -> Option<usize> {
        let (m, scheme) = match self.kind {
            Kind::Single(table) => {
                let c = char::from_u32(u32::from(table[usize::from(s[0] - 0x80)]))
                    .filter(|&c| c != '\0')?;
                let mut utf8 = [0; 4];
                out.extend_from_slice(c.encode_utf8(&mut utf8).as_bytes());
                return Some(1);
            }
            Kind::Multi(m, scheme) => (m, scheme),
        };
        let l = scheme.verify(s)?;
        let code = word(&s[..l]);
        let utf8 = m.to_utf8.get(&s[..l]);
        if utf8 != 0 {
            store(out, utf8);
            return Some(l);
        }
        if let Ok(k) = m
            .to_combined
            .binary_search_by_key(&code, |&(code, _, _)| code)
        {
            let (_, first, second) = m.to_combined[k];
            store(out, first);
            store(out, second);
            return Some(l);
        }
        let c = match scheme {
            Scheme::Gb18030 => char::from_u32(gb18030_char(code)).filter(|&c| c != '\0')?,
            _ => return None,
        };
        let mut utf8 = [0; 4];
        out.extend_from_slice(c.encode_utf8(&mut utf8).as_bytes());
        Some(l)
    }

    /// Postgres's error for the front of `bytes`, which `decode` stopped at: 22021 for bytes not
    /// a character of the encoding (NUL among them), 22P05 for one without a character of
    /// Unicode.
    pub fn decode_error(&self, bytes: &[u8]) -> Refusal {
        let (len, valid) = match self.kind {
            Kind::Single(_) => (1, bytes[0] != 0),
            Kind::Multi(_, scheme) => (
                scheme.mblen_or_incomplete(bytes),
                bytes[0] != 0 && scheme.verify(bytes).is_some(),
            ),
        };
        let name = self.name;
        let shown = shown(bytes, len);
        match valid {
            false => Refusal::new(
                "22021",
                format!("invalid byte sequence for encoding \"{name}\": {shown}"),
            ),
            true => Refusal::new(
                "22P05",
                format!(
                    "character with byte sequence {shown} in encoding \"{name}\" has no \
                     equivalent in encoding \"UTF8\""
                ),
            ),
        }
    }

    /// `text` in the encoding, after `out`, as UtfToLocal converts it: refused at a character the
    /// encoding has none of. Of two characters that are one of its combined characters, that
    /// one.
    pub fn encode(&self, text: &str, out: &mut BytesMut) -> Result<(), Refusal> {
        let bytes = text.as_bytes();
        let mut i = 0;
        while let Some(&b) = bytes.get(i) {
            let l = utf8_len(b);
            if l == 1 {
                out.put_u8(b);
                i += 1;
                continue;
            }
            let utf8 = &bytes[i..i + l];
            let code = match self.kind {
                Kind::Single(table) => {
                    let c = text[i..].chars().next().expect("a character starts here");
                    (table.iter().position(|&t| u32::from(t) == u32::from(c)))
                        .map_or(0, |b| b as u32 + 0x80)
                }
                Kind::Multi(m, scheme) => {
                    if let Some(&b2) = bytes.get(i + l) {
                        let l2 = utf8_len(b2);
                        let pair = (word(utf8), word(&bytes[i + l..i + l + l2]));
                        if let Ok(k) = m
                            .from_combined
                            .binary_search_by_key(&pair, |&(a, b, _)| (a, b))
                        {
                            store(out, m.from_combined[k].2);
                            i += l + l2;
                            continue;
                        }
                    }
                    match m.from_utf8.get(utf8) {
                        0 if scheme == Scheme::Gb18030 => {
                            let c = text[i..].chars().next().expect("a character starts here");
                            gb18030_code(u32::from(c))
                        }
                        code => code,
                    }
                }
            };
            if code == 0 {
                return Err(Refusal::new(
                    "22P05",
                    format!(
                        "character with byte sequence {} in encoding \"UTF8\" has no equivalent \
                         in encoding \"{}\"",
                        shown(utf8, l),
                        self.name
                    ),
                ));
            }
            store(out, code);
            i += l;
        }
        Ok(())
    }
}

/// Postgres's 22021 for the bytes `bytes` starts with: as many as their first says the character
/// has (pg_utf_mblen), of those there are.
pub(crate) fn invalid_utf8(bytes: &[u8]) -> Refusal {
    let len = match bytes[0] {
        b if b & 0xe0 == 0xc0 => 2,
        b if b & 0xf0 == 0xe0 => 3,
        b if b & 0xf8 == 0xf0 => 4,
        _ => 1,
    };
    let shown: Vec<String> = bytes
        .iter()
        .take(len)
        .map(|b| format!("0x{b:02x}"))
        .collect();
    Refusal::new(
        "22021",
        format!(
            "invalid byte sequence for encoding \"UTF8\": {}",
            shown.join(" ")
        ),
    )
}

/// A client's encoding (client_encoding): what the text it sends is converted from, and the text
/// it is sent to.
#[derive(Clone, Copy)]
pub enum Client {
    Utf8,
    /// Postgres converts nothing to and from it, and checks what the client sends as the
    /// server's encoding (pg_any_to_server).
    SqlAscii,
    Other(Conversion),
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl Client {
    /// The client encoding of Postgres's name; None for MULE_INTERNAL, which has no conversion
    /// to and from UTF-8.
    pub fn of(name: &'static str) -> Option<Self> {
        match name {
            "UTF8" => Some(Self::Utf8),
            "SQL_ASCII" => Some(Self::SqlAscii),
            name => Conversion::of(name).map(Self::Other),
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::Utf8 => "UTF8",
            Self::SqlAscii => "SQL_ASCII",
            Self::Other(conversion) => conversion.name,
        }
    }

    /// Whether text goes to the client as it is.
    pub fn is_utf8(&self) -> bool {
        !matches!(self, Self::Other(_))
    }

    /// The client's `bytes` as UTF-8, as pg_client_to_server converts them: refused at the first
    /// bytes not a character of the encoding (22021) or of none of Unicode (22P05).
    pub fn to_server<'a>(&self, bytes: &'a [u8]) -> Result<std::borrow::Cow<'a, str>, Refusal> {
        let conversion = match self {
            Self::Other(conversion) if !bytes.is_ascii() => conversion,
            _ => {
                let valid = match std::str::from_utf8(bytes) {
                    Ok(_) => bytes.len(),
                    Err(e) => e.valid_up_to(),
                };
                // The first NUL or bytes not UTF-8, as pg_verify_mbstr meets them.
                let bad = bytes[..valid].iter().position(|&b| b == 0).unwrap_or(valid);
                if bad < bytes.len() {
                    return Err(invalid_utf8(&bytes[bad..]));
                }
                return Ok(std::str::from_utf8(bytes).expect("checked as UTF-8").into());
            }
        };
        let mut out = BytesMut::with_capacity(bytes.len() * 3 / 2);
        let taken = conversion.decode(bytes, &mut out);
        if taken < bytes.len() {
            return Err(conversion.decode_error(&bytes[taken..]));
        }
        Ok(String::from_utf8(out.to_vec())
            .expect("a conversion writes UTF-8")
            .into())
    }

    /// `text` in the client's encoding, as pg_server_to_client converts it: refused at a
    /// character the encoding has none of (22P05).
    pub fn to_client<'a>(&self, text: &'a str) -> Result<std::borrow::Cow<'a, [u8]>, Refusal> {
        match self {
            Self::Other(conversion) if !text.is_ascii() => {
                let mut out = BytesMut::with_capacity(text.len());
                conversion.encode(text, &mut out)?;
                Ok(out.to_vec().into())
            }
            _ => Ok(text.as_bytes().into()),
        }
    }
}

impl pgwire::messages::encoding::ClientEncoding for Client {
    fn to_server<'a>(
        &self,
        bytes: &'a [u8],
    ) -> Result<std::borrow::Cow<'a, str>, pgwire::messages::encoding::EncodingError> {
        Client::to_server(self, bytes).map_err(encoding_error)
    }

    fn to_client<'a>(
        &self,
        text: &'a str,
    ) -> Result<std::borrow::Cow<'a, [u8]>, pgwire::messages::encoding::EncodingError> {
        Client::to_client(self, text).map_err(encoding_error)
    }
}

fn encoding_error(refusal: Refusal) -> pgwire::messages::encoding::EncodingError {
    pgwire::messages::encoding::EncodingError {
        code: refusal.code.to_owned(),
        message: refusal.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(name: &'static str, bytes: &[u8]) -> (String, usize) {
        let mut out = BytesMut::new();
        let n = Conversion::of(name).unwrap().decode(bytes, &mut out);
        (String::from_utf8(out.to_vec()).unwrap(), n)
    }

    fn encode(name: &'static str, text: &str) -> Result<Vec<u8>, String> {
        let mut out = BytesMut::new();
        match Conversion::of(name).unwrap().encode(text, &mut out) {
            Ok(()) => Ok(out.to_vec()),
            Err(e) => Err(e.to_string()),
        }
    }

    fn error(name: &'static str, bytes: &[u8]) -> String {
        Conversion::of(name)
            .unwrap()
            .decode_error(bytes)
            .to_string()
    }

    /// Codes Postgres 17.8 gives (convert_from, convert_to on meta): a map's, a combined
    /// character's both ways, and GB18030's ranges by arithmetic.
    #[test]
    fn converts_as_postgres() {
        assert_eq!(decode("SJIS", b"\x82\xa0\x95\x5cA"), ("あ表A".into(), 5));
        assert_eq!(decode("SJIS", b"\xb1"), ("ｱ".into(), 1));
        assert_eq!(decode("EUC_JP", b"\x8f\xb0\xa1"), ("丂".into(), 3));
        assert_eq!(
            decode("SHIFT_JIS_2004", b"\x82\xf5"),
            ("\u{304b}\u{309a}".into(), 2)
        );
        assert_eq!(
            encode("SHIFT_JIS_2004", "\u{304b}\u{309a}\u{304b}"),
            Ok(b"\x82\xf5\x82\xa9".to_vec())
        );
        assert_eq!(
            decode("GB18030", b"\x81\x30\xd3\x30"),
            ("\u{452}".into(), 4)
        );
        assert_eq!(
            decode("GB18030", b"\x90\x30\x81\x30"),
            ("\u{10000}".into(), 4)
        );
        assert_eq!(
            encode("GB18030", "\u{10ffff}"),
            Ok(b"\xe3\x32\x9a\x35".to_vec())
        );
        assert_eq!(encode("LATIN1", "é"), Ok(b"\xe9".to_vec()));
    }

    #[test]
    fn stops_where_postgres_does() {
        // An incomplete character, an invalid one, NUL.
        assert_eq!(decode("SJIS", b"a\x82"), ("a".into(), 1));
        assert_eq!(decode("SJIS", b"a\x81\x20b"), ("a".into(), 1));
        assert_eq!(decode("BIG5", b"a\x8d\x20"), ("a".into(), 1));
        assert_eq!(decode("EUC_JP", b"a\x00b"), ("a".into(), 1));
        assert_eq!(
            error("SJIS", b"\x81\x20bcd"),
            "invalid byte sequence for encoding \"SJIS\": 0x81 0x20"
        );
        assert_eq!(
            error("EUC_TW", b"\x8e\xa1"),
            "invalid byte sequence for encoding \"EUC_TW\": 0x8e 0xa1"
        );
        assert_eq!(
            error("GB18030", b"\x81"),
            "invalid byte sequence for encoding \"GB18030\": 0x81"
        );
        assert_eq!(
            error("EUC_JP", b"\x00"),
            "invalid byte sequence for encoding \"EUC_JP\": 0x00"
        );
        assert_eq!(
            error("SJIS", b"\x85\x40"),
            "character with byte sequence 0x85 0x40 in encoding \"SJIS\" has no equivalent in \
             encoding \"UTF8\""
        );
        assert_eq!(
            encode("SJIS", "a€"),
            Err(
                "character with byte sequence 0xe2 0x82 0xac in encoding \"UTF8\" has no \
                 equivalent in encoding \"SJIS\""
                    .into()
            )
        );
    }

    /// Every conversion of `STRATA_ENCODING_DUMP`, a file check-copy-encodings.sh writes from
    /// Postgres's convert_from and convert_to: `<encoding> to|from <hex> <hex result or error>`.
    #[test]
    #[ignore = "needs check-copy-encodings.sh's dump of Postgres's conversions"]
    fn matches_postgres_dump() {
        let path = std::env::var("STRATA_ENCODING_DUMP").expect("STRATA_ENCODING_DUMP");
        let dump = std::fs::read_to_string(path).unwrap();
        let hex = |s: &str| -> Vec<u8> {
            (0..s.len() / 2)
                .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap())
                .collect()
        };
        // pg_encoding_verifymbstr's stop: where the bytes are first not the encoding's.
        let unverified = |conversion: Conversion, s: &[u8]| -> Option<usize> {
            let mut i = 0;
            while let Some(&b) = s.get(i) {
                i += match (b, conversion.kind) {
                    (0, _) => return Some(i),
                    (0x01..0x80, _) | (_, Kind::Single(_)) => 1,
                    (_, Kind::Multi(_, scheme)) => match scheme.verify(&s[i..]) {
                        Some(l) => l,
                        None => return Some(i),
                    },
                };
            }
            None
        };
        let mut conversions = std::collections::HashMap::new();
        let mut checked = 0;
        let mut wrong = Vec::new();
        for line in dump.lines() {
            let mut parts = line.splitn(4, ' ');
            let (Some(name), Some(direction), Some(input), Some(expected)) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                panic!("bad line {line}");
            };
            let conversion = *conversions.entry(name.to_owned()).or_insert_with(|| {
                Conversion::of(Box::leak(name.to_owned().into_boxed_str())).unwrap()
            });
            let input = hex(input);
            let mut out = BytesMut::new();
            let failed = |e: Refusal| format!("{} {e}", crate::server::sqlstate(&e).unwrap());
            let got = match direction {
                // convert_from verifies the whole string first (pg_verify_mbstr), then converts.
                "to" => match unverified(conversion, &input) {
                    Some(k) => failed(conversion.decode_error(&input[k..])),
                    None => {
                        let n = conversion.decode(&input, &mut out);
                        match n == input.len() {
                            true => out.iter().map(|b| format!("{b:02x}")).collect(),
                            false => failed(conversion.decode_error(&input[n..])),
                        }
                    }
                },
                _ => match conversion.encode(std::str::from_utf8(&input).unwrap(), &mut out) {
                    Ok(()) => out.iter().map(|b| format!("{b:02x}")).collect(),
                    Err(e) => failed(e),
                },
            };
            checked += 1;
            if got != expected {
                wrong.push(format!("{line}\n  strata: {got}"));
            }
        }
        assert!(checked > 0);
        assert!(
            wrong.is_empty(),
            "{} of {checked} differ:\n{}",
            wrong.len(),
            wrong[..wrong.len().min(40)].join("\n")
        );
    }

    /// What pg_client_to_server and pg_server_to_client give a client of each kind (checked on
    /// Postgres 17 through the protocol, target/p6i4/e2.py, e3.py): SQL_ASCII's and UTF8's text
    /// is checked as UTF-8, NUL included, and goes out as it is.
    #[test]
    fn a_client_encoding_converts_as_postgres_does() {
        let client = |name| Client::of(name).unwrap();
        let to_server = |name, bytes: &[u8]| match client(name).to_server(bytes) {
            Ok(text) => Ok(text.into_owned()),
            Err(e) => Err(format!("{} {e}", e.code)),
        };
        let to_client = |name, text| match client(name).to_client(text) {
            Ok(bytes) => Ok(bytes.into_owned()),
            Err(e) => Err(format!("{} {e}", e.code)),
        };
        assert_eq!(
            to_server("LATIN1", b"caf\xe9\xff"),
            Ok("café\u{ff}".to_owned())
        );
        assert_eq!(to_server("SJIS", b"\x95\x5c'"), Ok("表'".to_owned()));
        assert_eq!(
            to_server("SJIS", b"a\x81\x20"),
            Err("22021 invalid byte sequence for encoding \"SJIS\": 0x81 0x20".to_owned())
        );
        assert_eq!(
            to_server("SJIS", b"-- \x82"),
            Err("22021 invalid byte sequence for encoding \"SJIS\": 0x82".to_owned())
        );
        assert_eq!(
            to_server("SJIS", b"\x85\x40"),
            Err(
                "22P05 character with byte sequence 0x85 0x40 in encoding \"SJIS\" has no \
                 equivalent in encoding \"UTF8\""
                    .to_owned()
            )
        );
        for name in ["UTF8", "SQL_ASCII"] {
            assert_eq!(to_server(name, "表".as_bytes()), Ok("表".to_owned()));
            assert_eq!(
                to_server(name, b"'\xe9';"),
                Err("22021 invalid byte sequence for encoding \"UTF8\": 0xe9 0x27 0x3b".to_owned())
            );
            assert_eq!(
                to_server(name, b"a\0\xff"),
                Err("22021 invalid byte sequence for encoding \"UTF8\": 0x00".to_owned())
            );
            assert_eq!(to_client(name, "日"), Ok("日".as_bytes().to_vec()));
        }
        assert_eq!(to_client("LATIN1", "café"), Ok(b"caf\xe9".to_vec()));
        assert_eq!(to_client("SJIS", "表"), Ok(b"\x95\x5c".to_vec()));
        assert_eq!(
            to_client("LATIN1", "a日"),
            Err(
                "22P05 character with byte sequence 0xe6 0x97 0xa5 in encoding \"UTF8\" has no \
                 equivalent in encoding \"LATIN1\""
                    .to_owned()
            )
        );
        assert!(Client::of("MULE_INTERNAL").is_none());
    }
}
