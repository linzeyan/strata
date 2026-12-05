//! Postgres's input of dates, times, timestamps and intervals (design.md D93): datetime.c's
//! ParseDateTime, DecodeDateTime, DecodeTimeOnly, DecodeInterval and DecodeISO8601Interval, with
//! their field rules, DateStyle orders, abbreviations and errors. Arrow's casts read ISO 8601 only
//! (`2021-01-01 10:00` fails for want of seconds), and Postgres's words for the rest (`Jan 5,
//! 2021`, `20210102`, `epoch`, `1 day ago`) not at all.
//!
//! Values are Arrow's: a date in days and a timestamp in microseconds since 1970, a time in
//! microseconds since midnight, an interval's months, days and nanoseconds. ±infinity are the
//! ends of i32 and i64 (types.rs Micros, Days), an infinite interval Postgres 17's: every field's.

use std::collections::HashMap;
use std::sync::OnceLock;

use chrono::{Duration, Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::datatypes::IntervalMonthDayNano;

use crate::server::Refusal;

const USECS_PER_SEC: i64 = 1_000_000;
const USECS_PER_MINUTE: i64 = 60 * USECS_PER_SEC;
const USECS_PER_HOUR: i64 = 60 * USECS_PER_MINUTE;
pub const USECS_PER_DAY: i64 = 24 * USECS_PER_HOUR;
pub const UNIX_EPOCH_JDATE: i32 = 2_440_588;
const DAYS_PER_MONTH: f64 = 30.0;
/// Postgres's last date, the Julian day of 5874898-01-01, and its first, 4714-11-24 BC.
const DATE_END_JULIAN: i64 = 2_147_483_494;
/// Postgres's first timestamp, 4714-11-24 BC, in microseconds since 1970.
const MIN_TIMESTAMP: i64 = -210_866_803_200_000_000;

/// The interval Postgres 17 holds for `infinity` and `-infinity`: every field at its end.
pub const INTERVAL_INFINITY: IntervalMonthDayNano = IntervalMonthDayNano {
    months: i32::MAX,
    days: i32::MAX,
    nanoseconds: i64::MAX,
};
pub const INTERVAL_MINUS_INFINITY: IntervalMonthDayNano = IntervalMonthDayNano {
    months: i32::MIN,
    days: i32::MIN,
    nanoseconds: i64::MIN,
};

/// DateStyle's field order, which decides what `01/02/03` is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Order {
    #[default]
    Mdy,
    Dmy,
    Ymd,
}

impl Order {
    /// The order of a DateStyle value as SET leaves it (`ISO, MDY`).
    pub fn of(date_style: &str) -> Self {
        let style = date_style.to_ascii_uppercase();
        if style.contains("DMY") {
            Self::Dmy
        } else if style.contains("YMD") {
            Self::Ymd
        } else {
            Self::Mdy
        }
    }
}

/// What a statement reads `now`, `today`, a timestamp without an offset and the field order
/// with: the session's.
#[derive(Clone, Debug, Default)]
pub struct Context {
    pub order: Order,
    /// The session's zone; None is UTC.
    pub zone: Option<Tz>,
    /// The statement's `now()`, in microseconds since 1970; None is the clock's.
    pub now: Option<i64>,
    /// IntervalStyle is sql_standard: a leading `-` negates every field of an interval.
    pub sql_standard: bool,
    /// xmloption is document: xml_in takes a document only (xml.rs).
    pub xml_document: bool,
}

impl Context {
    /// The session's, from a statement's options.
    pub fn of(config: &datafusion::common::config::ConfigOptions) -> Self {
        let styles = crate::settings::styles(config);
        Self {
            order: Order::of(&styles.date_style),
            zone: crate::timezone::session_zone(config).and_then(|zone| zone.parse().ok()),
            now: None,
            sql_standard: styles.interval_style.eq_ignore_ascii_case("sql_standard"),
            xml_document: crate::settings::xml_document(config),
        }
    }

    /// What xml_in takes: xmloption's.
    pub fn xml(&self) -> crate::xml::Mode {
        match self.xml_document {
            true => crate::xml::Mode::Document,
            false => crate::xml::Mode::Content,
        }
    }

    pub fn now(&self) -> i64 {
        self.now
            .unwrap_or_else(|| chrono::Utc::now().timestamp_micros())
    }

    /// The UTC offset of the session's zone at `utc`, in seconds east.
    fn offset_at(&self, utc: i64) -> i32 {
        match &self.zone {
            None => 0,
            Some(zone) => match chrono::DateTime::from_timestamp_micros(utc) {
                Some(at) => zone
                    .offset_from_utc_datetime(&at.naive_utc())
                    .fix()
                    .local_minus_utc(),
                None => 0,
            },
        }
    }
}

/// What went wrong, as datetime.c's DTERR codes; `refusal` words it as DateTimeParseError does.
#[derive(Debug, PartialEq)]
enum Dterr {
    BadFormat,
    FieldOverflow,
    MdFieldOverflow,
    IntervalOverflow,
    TzDispOverflow,
    BadTimezone(String),
}

fn refusal(error: Dterr, text: &str, type_name: &str) -> Refusal {
    let refusal = match error {
        Dterr::FieldOverflow => Refusal::new(
            "22008",
            format!("date/time field value out of range: \"{text}\""),
        ),
        Dterr::MdFieldOverflow => Refusal::new(
            "22008",
            format!("date/time field value out of range: \"{text}\""),
        )
        .hint("Perhaps you need a different \"datestyle\" setting."),
        Dterr::IntervalOverflow => Refusal::new(
            "22015",
            format!("interval field value out of range: \"{text}\""),
        ),
        Dterr::TzDispOverflow => Refusal::new(
            "22009",
            format!("time zone displacement out of range: \"{text}\""),
        ),
        Dterr::BadTimezone(zone) => {
            Refusal::new("22023", format!("time zone \"{zone}\" not recognized"))
        }
        Dterr::BadFormat => Refusal::new(
            "22007",
            format!("invalid input syntax for type {type_name}: \"{text}\""),
        ),
    };
    refusal.literal(text)
}

/// ParseDateTime's field kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Number,
    String,
    Date,
    Time,
    Tz,
    Special,
}

#[derive(Debug)]
struct Field {
    text: String,
    kind: Kind,
}

/// datetime.c's MAXDATEFIELDS and MAXDATELEN: longer input is refused as bad syntax.
const MAX_FIELDS: usize = 25;
const MAX_LEN: usize = 128;

/// ParseDateTime: `text` split into fields, lowercased, each with its kind.
fn parse_fields(text: &str) -> Result<Vec<Field>, Dterr> {
    let bytes = text.as_bytes();
    let mut fields = Vec::new();
    let mut length = 0;
    let mut i = 0;
    let at = |i: usize| bytes.get(i).copied().unwrap_or(0);
    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let mut field = String::new();
        let kind;
        if c.is_ascii_digit() {
            while at(i).is_ascii_digit() {
                field.push(at(i) as char);
                i += 1;
            }
            if at(i) == b':' {
                kind = Kind::Time;
                while at(i).is_ascii_digit() || at(i) == b':' || at(i) == b'.' {
                    field.push(at(i) as char);
                    i += 1;
                }
            } else if matches!(at(i), b'-' | b'/' | b'.') {
                let delimiter = at(i);
                field.push(delimiter as char);
                i += 1;
                if at(i).is_ascii_digit() {
                    let mut k = if delimiter == b'.' {
                        Kind::Number
                    } else {
                        Kind::Date
                    };
                    while at(i).is_ascii_digit() {
                        field.push(at(i) as char);
                        i += 1;
                    }
                    if at(i) == delimiter {
                        k = Kind::Date;
                        while at(i).is_ascii_digit() || at(i) == delimiter {
                            field.push(at(i) as char);
                            i += 1;
                        }
                    }
                    kind = k;
                } else {
                    kind = Kind::Date;
                    while at(i).is_ascii_alphanumeric() || at(i) == delimiter {
                        field.push(at(i).to_ascii_lowercase() as char);
                        i += 1;
                    }
                }
            } else {
                kind = Kind::Number;
            }
        } else if c == b'.' {
            field.push('.');
            i += 1;
            while at(i).is_ascii_digit() {
                field.push(at(i) as char);
                i += 1;
            }
            kind = Kind::Number;
        } else if c.is_ascii_alphabetic() {
            let mut k = Kind::String;
            while at(i).is_ascii_alphabetic() {
                field.push(at(i).to_ascii_lowercase() as char);
                i += 1;
            }
            // A date with embedded punctuation (`jan-05-2021`) or a zone name
            // (`america/new_york`), unless what came so far is one of the words.
            let is_date = match at(i) {
                b'-' | b'/' | b'.' => true,
                b'+' => special(&field).is_none(),
                d if d.is_ascii_digit() => special(&field).is_none(),
                _ => false,
            };
            if is_date {
                k = Kind::Date;
                loop {
                    field.push(at(i).to_ascii_lowercase() as char);
                    i += 1;
                    let next = at(i);
                    if !(matches!(next, b'+' | b'-' | b'/' | b'_' | b'.' | b':')
                        || next.is_ascii_alphanumeric())
                    {
                        break;
                    }
                }
            }
            kind = k;
        } else if c == b'+' || c == b'-' {
            field.push(c as char);
            i += 1;
            while at(i).is_ascii_whitespace() && at(i) != 0 {
                i += 1;
            }
            if at(i).is_ascii_digit() {
                kind = Kind::Tz;
                field.push(at(i) as char);
                i += 1;
                while at(i).is_ascii_digit() || matches!(at(i), b':' | b'.' | b'-') {
                    field.push(at(i) as char);
                    i += 1;
                }
            } else if at(i).is_ascii_alphabetic() {
                kind = Kind::Special;
                while at(i).is_ascii_alphabetic() {
                    field.push(at(i).to_ascii_lowercase() as char);
                    i += 1;
                }
            } else {
                return Err(Dterr::BadFormat);
            }
        } else if c.is_ascii_punctuation() {
            i += 1;
            continue;
        } else {
            return Err(Dterr::BadFormat);
        }
        length += field.len() + 1;
        if fields.len() == MAX_FIELDS || length > MAX_LEN + MAX_FIELDS {
            return Err(Dterr::BadFormat);
        }
        fields.push(Field { text: field, kind });
    }
    Ok(fields)
}

/// The kinds of datetime.c's token table entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Token {
    Reserved(Reserved),
    Month(i32),
    Dow,
    AmPm(bool),
    AdBc(bool),
    Ignore,
    /// A unit before a number: `j` (Julian day) or `t` (ISO 8601's time).
    Units(Unit),
    IsoTime,
    DstModifier,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reserved {
    Now,
    Today,
    Tomorrow,
    Yesterday,
    Zulu,
    Epoch,
    Late,
    Early,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unit {
    Julian,
    /// Units a timestamp accepts as words but no number may follow.
    Other,
}

/// datetime.c's datetktbl, compared on its first 10 characters, as datebsearch does.
fn special(word: &str) -> Option<Token> {
    use Reserved::*;
    let word = word.get(..10).unwrap_or(word);
    Some(match word {
        "-infinity" => Token::Reserved(Early),
        "infinity" | "+infinity" => Token::Reserved(Late),
        "ad" => Token::AdBc(false),
        "bc" => Token::AdBc(true),
        "allballs" => Token::Reserved(Zulu),
        "am" => Token::AmPm(false),
        "pm" => Token::AmPm(true),
        "at" | "on" => Token::Ignore,
        "jan" | "january" => Token::Month(1),
        "feb" | "february" => Token::Month(2),
        "mar" | "march" => Token::Month(3),
        "apr" | "april" => Token::Month(4),
        "may" => Token::Month(5),
        "jun" | "june" => Token::Month(6),
        "jul" | "july" => Token::Month(7),
        "aug" | "august" => Token::Month(8),
        "sep" | "sept" | "september" => Token::Month(9),
        "oct" | "october" => Token::Month(10),
        "nov" | "november" => Token::Month(11),
        "dec" | "december" => Token::Month(12),
        "sun" | "sunday" | "mon" | "monday" | "tue" | "tues" | "tuesday" | "wed" | "weds"
        | "wednesday" | "thu" | "thur" | "thurs" | "thursday" | "fri" | "friday" | "sat"
        | "saturday" => Token::Dow,
        "dst" => Token::DstModifier,
        "epoch" => Token::Reserved(Epoch),
        "now" => Token::Reserved(Now),
        "today" => Token::Reserved(Today),
        "tomorrow" => Token::Reserved(Tomorrow),
        "yesterday" => Token::Reserved(Yesterday),
        "j" | "jd" | "julian" => Token::Units(Unit::Julian),
        "d" | "dow" | "doy" | "h" | "isodow" | "isoyear" | "m" | "mm" | "s" | "y" => {
            Token::Units(Unit::Other)
        }
        "t" => Token::IsoTime,
        _ => return None,
    })
}

/// What an abbreviation of timezonesets/Default stands for.
#[derive(Clone, Copy, Debug)]
enum Abbrev {
    /// A fixed offset, seconds east; `dst` for a daylight-saving one.
    Fixed { offset: i32, dst: bool },
    /// A zone, whose offset at the instant it is.
    Zone(chrono_tz::Tz),
}

fn abbreviations() -> &'static HashMap<String, Abbrev> {
    static TABLE: OnceLock<HashMap<String, Abbrev>> = OnceLock::new();
    TABLE.get_or_init(|| {
        include_str!("tz_abbrevs.txt")
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
            .filter_map(|line| {
                let mut words = line.split_whitespace();
                let name = words.next()?.to_ascii_lowercase();
                let what = words.next()?;
                let abbrev = match what.parse::<i32>() {
                    Ok(offset) => Abbrev::Fixed {
                        offset,
                        dst: words.next() == Some("D"),
                    },
                    Err(_) => Abbrev::Zone(what.parse().ok()?),
                };
                Some((name, abbrev))
            })
            .collect()
    })
}

/// pg_timezone_abbrevs at `now`: each abbreviation of timezonesets/Default, in upper case and
/// Postgres's order, its offset in seconds east and whether it is a daylight-saving one. One that
/// stands for a zone takes the zone's offset at `now`, as the input of a time in it does here:
/// Postgres's takes the offset the zone last had under that abbreviation, of a list of the zone's
/// transitions chrono-tz does not give.
pub fn abbreviation_rows(now: chrono::DateTime<chrono::Utc>) -> Vec<(String, i32, bool)> {
    use chrono_tz::OffsetComponents;
    let mut rows: Vec<(String, i32, bool)> = (abbreviations().iter())
        .map(|(name, abbrev)| match abbrev {
            Abbrev::Fixed { offset, dst } => (name.to_ascii_uppercase(), *offset, *dst),
            Abbrev::Zone(zone) => {
                let offset = zone.offset_from_utc_datetime(&now.naive_utc());
                let east = offset.fix().local_minus_utc();
                (
                    name.to_ascii_uppercase(),
                    east,
                    !offset.dst_offset().is_zero(),
                )
            }
        })
        .collect();
    rows.sort();
    rows
}

/// What DecodeTimezoneName finds a zone's name to be.
pub enum NamedZone {
    /// A fixed offset, seconds east: an abbreviation's (`EST`), or a POSIX zone's of a standard
    /// offset only (`UTC+5`, `<+08>-8`, `+05`), whose hours count west.
    Fixed(i32),
    Zone(chrono_tz::Tz),
}

/// DecodeTimezoneName, the zone timezone() and date_trunc are given: an abbreviation, then a zone
/// of the database, then (pg_tzset) a POSIX zone. None for a name none of them is.
pub fn timezone_name(name: &str) -> Option<NamedZone> {
    match abbreviations().get(&name.to_ascii_lowercase()) {
        Some(Abbrev::Fixed { offset, .. }) => return Some(NamedZone::Fixed(*offset)),
        Some(Abbrev::Zone(zone)) => return Some(NamedZone::Zone(*zone)),
        None => {}
    }
    if let Some(zone) = named_zone(name) {
        return Some(NamedZone::Zone(zone));
    }
    posix_offset(name).map(NamedZone::Fixed)
}

/// DecodeTimezoneAbbrevPrefix, to_timestamp's TZ: the longest abbreviation the text starts with,
/// of letters only and at most TOKMAXLEN of them; its length and zone.
pub(crate) fn timezone_abbreviation_prefix(text: &str) -> Option<(usize, NamedZone)> {
    const TOKMAXLEN: usize = 10;
    let letters = (text.bytes().take(TOKMAXLEN))
        .take_while(u8::is_ascii_alphabetic)
        .count();
    (1..=letters).rev().find_map(|len| {
        let zone = match abbreviations().get(&text[..len].to_ascii_lowercase())? {
            Abbrev::Fixed { offset, .. } => NamedZone::Fixed(*offset),
            Abbrev::Zone(zone) => NamedZone::Zone(*zone),
        };
        Some((len, zone))
    })
}

/// parse_sane_timezone, make_timestamptz's zone: `+hh[:mm[:ss]]` or `+hhmm` east of UTC, as in an
/// input's zone, else a name as timezone_name finds it. A leading digit is refused rather than read
/// as a POSIX zone, west.
pub(crate) fn sane_timezone(name: &str) -> Result<NamedZone, Refusal> {
    let unknown = || Refusal::new("22023", format!("time zone \"{name}\" not recognized"));
    if name.starts_with(|c: char| c.is_ascii_digit()) {
        return Err(Refusal::new(
            "22023",
            format!("invalid input syntax for type numeric time zone: \"{name}\""),
        )
        .hint("Numeric time zones must have \"-\" or \"+\" as first character."));
    }
    match decode_timezone(name) {
        Ok(east) => Ok(NamedZone::Fixed(east)),
        Err(Dterr::TzDispOverflow) => Err(Refusal::new(
            "22023",
            format!("numeric time zone \"{name}\" out of range"),
        )),
        Err(Dterr::BadFormat) => timezone_name(name).ok_or_else(unknown),
        Err(_) => Err(unknown()),
    }
}

/// A POSIX zone without daylight-saving rules: a name of letters or in `<>`, possibly none, and
/// `[+-]hh[:mm[:ss]]` west of UTC; in seconds east.
fn posix_offset(spec: &str) -> Option<i32> {
    let rest = match spec.strip_prefix('<') {
        Some(quoted) => &quoted[quoted.find('>')? + 1..],
        None => spec.trim_start_matches(|c: char| c.is_ascii_alphabetic()),
    };
    let (west, digits) = match rest.as_bytes().first()? {
        b'+' => (true, &rest[1..]),
        b'-' => (false, &rest[1..]),
        _ => (true, rest),
    };
    let parts: Vec<&str> = digits.split(':').collect();
    if parts.len() > 3 {
        return None;
    }
    let mut seconds = 0;
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() || part.len() > 3 || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let value: i32 = part.parse().ok()?;
        let limit = if i == 0 { 167 } else { 59 };
        if value > limit {
            return None;
        }
        seconds = seconds * 60 + value;
    }
    seconds *= [3600, 60, 1][parts.len() - 1];
    Some(if west { -seconds } else { seconds })
}

/// A zone named in the input (`america/new_york`, any case), as pg_tzset finds it.
fn named_zone(name: &str) -> Option<chrono_tz::Tz> {
    crate::timezone::canonical(name).and_then(|name| name.parse().ok())
}

/// The field masks of datetime.c (DTK_M).
mod mask {
    pub const YEAR: u32 = 1 << 0;
    pub const MONTH: u32 = 1 << 1;
    pub const DAY: u32 = 1 << 2;
    pub const HOUR: u32 = 1 << 3;
    pub const MINUTE: u32 = 1 << 4;
    pub const SECOND: u32 = 1 << 5;
    pub const MILLISECOND: u32 = 1 << 6;
    pub const MICROSECOND: u32 = 1 << 7;
    pub const TZ: u32 = 1 << 8;
    pub const DTZ: u32 = 1 << 9;
    pub const DTZMOD: u32 = 1 << 10;
    pub const DOW: u32 = 1 << 11;
    pub const DOY: u32 = 1 << 12;
    pub const AMPM: u32 = 1 << 13;
    pub const ADBC: u32 = 1 << 14;
    pub const WEEK: u32 = 1 << 17;
    pub const DECADE: u32 = 1 << 18;
    pub const CENTURY: u32 = 1 << 19;
    pub const MILLENNIUM: u32 = 1 << 20;
    pub const DATE: u32 = YEAR | MONTH | DAY;
    pub const TIME: u32 = HOUR | MINUTE | SECOND | MILLISECOND | MICROSECOND;
    pub const ALL_SECONDS: u32 = SECOND | MILLISECOND | MICROSECOND;
}

/// struct pg_tm and fsec_t, as DecodeDateTime fills them.
#[derive(Clone, Copy, Debug, Default)]
struct Tm {
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    minute: i32,
    second: i32,
    usec: i64,
    yday: i32,
}

/// What DecodeDateTime makes of the input (its dtype).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Decoded {
    Date,
    Epoch,
    Late,
    Early,
}

/// strtoint: an optional sign and digits at the start of `s`, and where they end.
fn leading_int(s: &str) -> Result<(i64, &str), Dterr> {
    let s = s.trim_start();
    let digits_at = usize::from(s.starts_with(['+', '-']));
    let end = s[digits_at..]
        .find(|c: char| !c.is_ascii_digit())
        .map_or(s.len(), |e| e + digits_at);
    if end == digits_at {
        return Err(Dterr::BadFormat);
    }
    let value: i64 = s[..end].parse().map_err(|_| Dterr::FieldOverflow)?;
    Ok((value, &s[end..]))
}

/// strtoint for an int's range, ERANGE as FieldOverflow.
fn leading_i32(s: &str) -> Result<(i32, &str), Dterr> {
    let (value, rest) = leading_int(s)?;
    let value = i32::try_from(value).map_err(|_| Dterr::FieldOverflow)?;
    Ok((value, rest))
}

/// ParseFractionalSecond: `.ddd` as microseconds; nothing may follow.
fn fractional_second(s: &str) -> Result<i64, Dterr> {
    let fraction = fraction(s)?;
    Ok((fraction * 1e6).round_ties_even() as i64)
}

/// ParseFraction: `.ddd` as a fraction; nothing may follow.
fn fraction(s: &str) -> Result<f64, Dterr> {
    if s == "." {
        return Ok(0.0);
    }
    if !s.starts_with('.') || !s[1..].bytes().all(|b| b.is_ascii_digit()) {
        return Err(Dterr::BadFormat);
    }
    format!("0{s}").parse().map_err(|_| Dterr::BadFormat)
}

/// DecodeTime: `hh:mm[:ss[.fff]]`, or `mm:ss.fff`.
fn decode_time(s: &str, tm: &mut Tm) -> Result<(), Dterr> {
    let (hour, rest) = leading_i32(s)?;
    tm.hour = hour;
    let rest = rest.strip_prefix(':').ok_or(Dterr::BadFormat)?;
    let (minute, rest) = leading_i32(rest)?;
    tm.minute = minute;
    if rest.is_empty() {
        tm.second = 0;
        tm.usec = 0;
    } else if rest.starts_with('.') {
        tm.usec = fractional_second(rest)?;
        tm.second = tm.minute;
        tm.minute = tm.hour;
        tm.hour = 0;
    } else if let Some(rest) = rest.strip_prefix(':') {
        let (second, rest) = leading_i32(rest)?;
        tm.second = second;
        tm.usec = 0;
        if rest.starts_with('.') {
            tm.usec = fractional_second(rest)?;
        } else if !rest.is_empty() {
            return Err(Dterr::BadFormat);
        }
    } else {
        return Err(Dterr::BadFormat);
    }
    if tm.hour < 0
        || !(0..60).contains(&tm.minute)
        || !(0..=60).contains(&tm.second)
        || !(0..=USECS_PER_SEC).contains(&tm.usec)
    {
        return Err(Dterr::FieldOverflow);
    }
    Ok(())
}

/// time_overflows: a time past 24:00:00.
fn time_overflows(tm: &Tm) -> bool {
    if !(0..=24).contains(&tm.hour)
        || !(0..60).contains(&tm.minute)
        || !(0..=60).contains(&tm.second)
        || !(0..=USECS_PER_SEC).contains(&tm.usec)
    {
        return true;
    }
    time_of(tm) > USECS_PER_DAY
}

fn time_of(tm: &Tm) -> i64 {
    ((i64::from(tm.hour) * 60 + i64::from(tm.minute)) * 60 + i64::from(tm.second)) * USECS_PER_SEC
        + tm.usec
}

/// DecodeTimezone: `+hh[:mm[:ss]]` or `+hhmm`, in seconds east of UTC.
fn decode_timezone(s: &str) -> Result<i32, Dterr> {
    let negative = match s.as_bytes().first() {
        Some(b'+') => false,
        Some(b'-') => true,
        _ => return Err(Dterr::BadFormat),
    };
    let overflow = |_| Dterr::TzDispOverflow;
    let digits = &s[1..];
    let (mut hour, rest) = leading_int(digits).map_err(|e| match e {
        Dterr::FieldOverflow => Dterr::TzDispOverflow,
        e => e,
    })?;
    let (mut minute, mut second, mut rest) = (0, 0, rest);
    if let Some(after) = rest.strip_prefix(':') {
        let (m, after) = leading_int(after)?;
        minute = m;
        rest = after;
        if let Some(after) = rest.strip_prefix(':') {
            let (sec, after) = leading_int(after)?;
            second = sec;
            rest = after;
        }
    } else if rest.is_empty() && s.len() > 3 {
        minute = hour % 100;
        hour /= 100;
    }
    if !(0..=15).contains(&hour) || !(0..60).contains(&minute) || !(0..60).contains(&second) {
        return Err(Dterr::TzDispOverflow);
    }
    let offset = i32::try_from((hour * 60 + minute) * 60 + second).map_err(overflow)?;
    if !rest.is_empty() {
        return Err(Dterr::BadFormat);
    }
    Ok(if negative { -offset } else { offset })
}

/// DecodeNumberField: a run of digits: `yyyymmdd`, `yymmdd`, `hhmmss`, `hhmm`, with a fraction.
/// Returns the mask of the fields set.
fn decode_number_field(
    s: &str,
    fmask: u32,
    tm: &mut Tm,
    is2digits: &mut bool,
) -> Result<u32, Dterr> {
    let mut s = s;
    if let Some(point) = s.find('.') {
        let fraction = &s[point..];
        tm.usec = if fraction.len() == 1 {
            0
        } else {
            let value: f64 = format!("0{fraction}")
                .parse()
                .map_err(|_| Dterr::BadFormat)?;
            (value * 1e6).round_ties_even() as i64
        };
        s = &s[..point];
    } else if fmask & mask::DATE != mask::DATE && s.len() >= 6 {
        let n = s.len();
        let number = |part: &str| part.parse::<i32>().unwrap_or(0);
        tm.day = number(&s[n - 2..]);
        tm.month = number(&s[n - 4..n - 2]);
        tm.year = number(&s[..n - 4]);
        if n - 4 == 2 {
            *is2digits = true;
        }
        return Ok(mask::DATE);
    }
    if fmask & mask::TIME != mask::TIME {
        let number = |part: &str| part.parse::<i32>().unwrap_or(0);
        if s.len() == 6 {
            tm.second = number(&s[4..]);
            tm.minute = number(&s[2..4]);
            tm.hour = number(&s[..2]);
            return Ok(mask::TIME);
        } else if s.len() == 4 {
            tm.second = 0;
            tm.minute = number(&s[2..]);
            tm.hour = number(&s[..2]);
            return Ok(mask::TIME);
        }
    }
    Err(Dterr::BadFormat)
}

/// DecodeNumber: one number of a date, placed by what came before and DateStyle's order.
fn decode_number(
    s: &str,
    text_month: bool,
    fmask: u32,
    tm: &mut Tm,
    is2digits: &mut bool,
    order: Order,
) -> Result<u32, Dterr> {
    let (value, rest) = leading_i32(s)?;
    let digits = s.len() - rest.len();
    if rest.starts_with('.') {
        if digits > 2 {
            return decode_number_field(s, fmask | mask::DATE, tm, is2digits);
        }
        tm.usec = fractional_second(rest)?;
    } else if !rest.is_empty() {
        return Err(Dterr::BadFormat);
    }
    let flen = s.len();
    if flen == 3 && fmask & mask::DATE == mask::YEAR && (1..=366).contains(&value) {
        tm.yday = value;
        return Ok(mask::DOY | mask::MONTH | mask::DAY);
    }
    let tmask = match fmask & mask::DATE {
        0 => {
            if flen >= 3 || order == Order::Ymd {
                tm.year = value;
                mask::YEAR
            } else if order == Order::Dmy {
                tm.day = value;
                mask::DAY
            } else {
                tm.month = value;
                mask::MONTH
            }
        }
        mask::YEAR => {
            tm.month = value;
            mask::MONTH
        }
        mask::MONTH => {
            if text_month {
                if flen >= 3 || order == Order::Ymd {
                    tm.year = value;
                    mask::YEAR
                } else {
                    tm.day = value;
                    mask::DAY
                }
            } else {
                tm.day = value;
                mask::DAY
            }
        }
        m if m == mask::YEAR | mask::MONTH => {
            if text_month && flen >= 3 && *is2digits {
                tm.day = tm.year;
                tm.year = value;
                *is2digits = false;
            } else {
                tm.day = value;
            }
            mask::DAY
        }
        mask::DAY => {
            tm.month = value;
            mask::MONTH
        }
        m if m == mask::MONTH | mask::DAY => {
            tm.year = value;
            mask::YEAR
        }
        mask::DATE => return decode_number_field(s, fmask, tm, is2digits),
        _ => return Err(Dterr::BadFormat),
    };
    if tmask == mask::YEAR {
        *is2digits = flen <= 2;
    }
    Ok(tmask)
}

/// DecodeDate: a date with separators (`2021-01-05`, `jan-05-2021`, `2021.005`).
fn decode_date(
    s: &str,
    fmask: u32,
    tm: &mut Tm,
    is2digits: &mut bool,
    order: Order,
) -> Result<u32, Dterr> {
    let mut parts: Vec<&str> = Vec::new();
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() && parts.len() < MAX_FIELDS {
        while i < bytes.len() && !bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        if i == bytes.len() {
            return Err(Dterr::BadFormat);
        }
        let start = i;
        if bytes[i].is_ascii_digit() {
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        } else {
            while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
                i += 1;
            }
        }
        parts.push(&s[start..i]);
        if i < bytes.len() {
            i += 1;
        }
    }
    let mut fmask = fmask;
    let mut tmask = 0;
    let mut text_month = false;
    let mut numbers = Vec::new();
    for part in parts {
        if part.as_bytes()[0].is_ascii_alphabetic() {
            let dmask = match special(part) {
                Some(Token::Ignore) => continue,
                Some(Token::Month(month)) => {
                    tm.month = month;
                    text_month = true;
                    mask::MONTH
                }
                _ => return Err(Dterr::BadFormat),
            };
            if fmask & dmask != 0 {
                return Err(Dterr::BadFormat);
            }
            fmask |= dmask;
            tmask |= dmask;
        } else {
            numbers.push(part);
        }
    }
    for part in numbers {
        if part.is_empty() {
            return Err(Dterr::BadFormat);
        }
        let dmask = decode_number(part, text_month, fmask, tm, is2digits, order)?;
        if fmask & dmask != 0 {
            return Err(Dterr::BadFormat);
        }
        fmask |= dmask;
        tmask |= dmask;
    }
    if fmask & !(mask::DOY | mask::TZ) != mask::DATE {
        return Err(Dterr::BadFormat);
    }
    Ok(tmask)
}

/// date2j: the Julian day of a proleptic Gregorian date, year 0 being 1 BC.
pub fn date2j(year: i32, month: i32, day: i32) -> i64 {
    let (mut year, mut month) = (i64::from(year), i64::from(month));
    if month > 2 {
        month += 1;
        year += 4800;
    } else {
        month += 13;
        year += 4799;
    }
    let century = year / 100;
    let mut julian = year * 365 - 32167;
    julian += year / 4 - century + century / 4;
    julian += 7834 * month / 256 + i64::from(day);
    julian
}

/// j2date: the year, month and day of a Julian day.
pub fn j2date(jd: i64) -> (i32, i32, i32) {
    let mut julian = (jd + 32044) as u64;
    let mut quad = julian / 146097;
    let extra = (julian - quad * 146097) * 4 + 3;
    julian += 60 + quad * 3 + extra / 146097;
    quad = julian / 1461;
    julian -= quad * 1461;
    let mut y = julian * 4 / 1461;
    julian = if y != 0 {
        (julian + 305) % 365
    } else {
        (julian + 306) % 366
    } + 123;
    y += quad * 4;
    let year = y as i64 - 4800;
    let quad = julian * 2141 / 65536;
    let day = julian - 7834 * quad / 256;
    let month = (quad + 10) % 12 + 1;
    (year as i32, month as i32, day as i32)
}

/// date2timestamp: a date's timestamp at midnight, infinity's; a date past timestamp's year 294276
/// is 22008, as in Postgres. So are those from 294247-01-11 to 294276, whose microseconds since 1970
/// are past i64 (Postgres counts from 2000).
pub fn date_timestamp(days: i32) -> Result<i64, Refusal> {
    match days {
        i32::MAX => Ok(i64::MAX),
        i32::MIN => Ok(i64::MIN),
        days => (i64::from(days).checked_mul(USECS_PER_DAY))
            .ok_or_else(|| Refusal::new("22008", "date out of range for timestamp")),
    }
}

/// EncodeDateOnly: a finite date (days since 1970) in `date_style`. chrono's NaiveDate ends at
/// year 262142; Postgres's dates run to 5874897.
pub fn date_text(days: i32, date_style: &str) -> String {
    use pgwire::types::format::date_style::{DateStyle, DateStyleDisplayStyle};

    let style = DateStyle::new(date_style);
    let (year, month, day) = j2date(i64::from(days) + i64::from(UNIX_EPOCH_JDATE));
    let shown = if year > 0 { year } else { 1 - year };
    let (first, second) = match style.day_first() {
        true => (day, month),
        false => (month, day),
    };
    let mut text = match style.style() {
        DateStyleDisplayStyle::ISO => format!("{shown:04}-{month:02}-{day:02}"),
        DateStyleDisplayStyle::SQL => format!("{first:02}/{second:02}/{shown:04}"),
        DateStyleDisplayStyle::German => format!("{day:02}.{month:02}.{shown:04}"),
        DateStyleDisplayStyle::Postgres => format!("{first:02}-{second:02}-{shown:04}"),
    };
    if year <= 0 {
        text.push_str(" BC");
    }
    text
}

pub(crate) fn is_leap(year: i32) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

pub(crate) fn days_in_month(year: i32, month: i32) -> i32 {
    const DAYS: [i32; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    DAYS[(month - 1) as usize] + i32::from(month == 2 && is_leap(year))
}

/// ValidateDate: years made AD, BC or 20th/21st-century, the day of year resolved, ranges.
fn validate_date(
    fmask: u32,
    julian: bool,
    is2digits: bool,
    bc: bool,
    tm: &mut Tm,
) -> Result<(), Dterr> {
    if fmask & mask::YEAR != 0 {
        if julian {
        } else if bc {
            if tm.year <= 0 {
                return Err(Dterr::FieldOverflow);
            }
            tm.year = -(tm.year - 1);
        } else if is2digits {
            if tm.year < 0 {
                return Err(Dterr::FieldOverflow);
            }
            if tm.year < 70 {
                tm.year += 2000;
            } else if tm.year < 100 {
                tm.year += 1900;
            }
        } else if tm.year <= 0 {
            return Err(Dterr::FieldOverflow);
        }
    }
    if fmask & mask::DOY != 0 {
        let (year, month, day) = j2date(date2j(tm.year, 1, 1) + i64::from(tm.yday) - 1);
        (tm.year, tm.month, tm.day) = (year, month, day);
    }
    if fmask & mask::MONTH != 0 && !(1..=12).contains(&tm.month) {
        return Err(Dterr::MdFieldOverflow);
    }
    if fmask & mask::DAY != 0 && !(1..=31).contains(&tm.day) {
        return Err(Dterr::MdFieldOverflow);
    }
    if fmask & mask::DATE == mask::DATE && tm.day > days_in_month(tm.year, tm.month) {
        return Err(Dterr::FieldOverflow);
    }
    Ok(())
}

/// Where the offset of the input comes from, once the date is known.
enum Zone {
    /// Given: seconds east of UTC.
    Offset(i32),
    /// A zone name or an abbreviation that stands for one.
    Named(chrono_tz::Tz),
    /// None given: the session's.
    Session,
}

/// DecodeDateTime, or DecodeTimeOnly with `time_only`: the fields of a date, time, timestamp
/// or timestamptz, and the zone the input gives.
fn decode(fields: &[Field], cx: &Context, time_only: bool) -> Result<(Decoded, Tm, Zone), Dterr> {
    let mut tm = Tm::default();
    let mut fmask = 0u32;
    let mut prefix: Option<Token> = None;
    let mut decoded = Decoded::Date;
    let mut text_month = false;
    let mut julian = false;
    let mut is2digits = false;
    let mut bc = false;
    let mut meridian: Option<bool> = None;
    let mut zone = Zone::Session;
    let mut dst_modifier = false;
    for (i, field) in fields.iter().enumerate() {
        let text = field.text.as_str();
        let tmask;
        match field.kind {
            Kind::Date if time_only => {
                // DecodeTimeOnly takes a date only where it leads a time.
                let n = fields.len();
                if i == 0
                    && n >= 2
                    && (fields[n - 1].kind == Kind::Date || fields[1].kind == Kind::Time)
                {
                    tmask = decode_date(text, fmask, &mut tm, &mut is2digits, cx.order)?;
                } else if text.as_bytes()[0].is_ascii_digit() {
                    if fmask & mask::TIME == mask::TIME {
                        return Err(Dterr::BadFormat);
                    }
                    let dash = text.find('-').ok_or(Dterr::BadFormat)?;
                    zone = Zone::Offset(decode_timezone(&text[dash..])?);
                    tmask = decode_number_field(
                        &text[..dash],
                        fmask | mask::DATE,
                        &mut tm,
                        &mut is2digits,
                    )? | mask::TZ;
                } else {
                    let named =
                        named_zone(text).ok_or_else(|| Dterr::BadTimezone(text.to_owned()))?;
                    zone = Zone::Named(named);
                    tmask = mask::TZ;
                }
            }
            Kind::Date => {
                if prefix == Some(Token::Units(Unit::Julian)) {
                    let (day, rest) = leading_int(text)?;
                    if day < 0 {
                        return Err(Dterr::FieldOverflow);
                    }
                    (tm.year, tm.month, tm.day) = j2date(day);
                    julian = true;
                    zone = Zone::Offset(decode_timezone(rest)?);
                    tmask = mask::DATE | mask::TIME | mask::TZ;
                    prefix = None;
                } else if prefix.is_some()
                    || fmask & (mask::MONTH | mask::DAY) == mask::MONTH | mask::DAY
                {
                    if text.as_bytes()[0].is_ascii_digit() || prefix.is_some() {
                        if prefix.is_some() {
                            if prefix != Some(Token::IsoTime) {
                                return Err(Dterr::BadFormat);
                            }
                            prefix = None;
                        }
                        if fmask & mask::TIME == mask::TIME {
                            return Err(Dterr::BadFormat);
                        }
                        let dash = text.find('-').ok_or(Dterr::BadFormat)?;
                        zone = Zone::Offset(decode_timezone(&text[dash..])?);
                        tmask = decode_number_field(&text[..dash], fmask, &mut tm, &mut is2digits)?
                            | mask::TZ;
                    } else {
                        let named =
                            named_zone(text).ok_or_else(|| Dterr::BadTimezone(text.to_owned()))?;
                        zone = Zone::Named(named);
                        tmask = mask::TZ;
                    }
                } else {
                    tmask = decode_date(text, fmask, &mut tm, &mut is2digits, cx.order)?;
                }
            }
            Kind::Time => {
                if let Some(p) = prefix {
                    if p != Token::IsoTime {
                        return Err(Dterr::BadFormat);
                    }
                    prefix = None;
                }
                decode_time(text, &mut tm)?;
                tmask = mask::TIME;
                if time_overflows(&tm) {
                    return Err(Dterr::FieldOverflow);
                }
            }
            Kind::Tz => {
                zone = Zone::Offset(decode_timezone(text)?);
                tmask = mask::TZ;
            }
            Kind::Number => {
                if let Some(p) = prefix {
                    let (value, rest) = leading_i32(text)?;
                    if !rest.is_empty() && !rest.starts_with('.') {
                        return Err(Dterr::BadFormat);
                    }
                    match p {
                        Token::Units(Unit::Julian) => {
                            if value < 0 {
                                return Err(Dterr::FieldOverflow);
                            }
                            (tm.year, tm.month, tm.day) = j2date(i64::from(value));
                            julian = true;
                            let mut t = mask::DATE;
                            if rest.starts_with('.') {
                                let day = fraction(rest)? * USECS_PER_DAY as f64;
                                let usecs = day as i64;
                                tm.hour = (usecs / USECS_PER_HOUR) as i32;
                                tm.minute = (usecs / USECS_PER_MINUTE % 60) as i32;
                                tm.second = (usecs / USECS_PER_SEC % 60) as i32;
                                tm.usec = usecs % USECS_PER_SEC;
                                t |= mask::TIME;
                            }
                            tmask = t;
                        }
                        Token::IsoTime => {
                            let t = decode_number_field(
                                text,
                                fmask | mask::DATE,
                                &mut tm,
                                &mut is2digits,
                            )?;
                            if t != mask::TIME {
                                return Err(Dterr::BadFormat);
                            }
                            tmask = t;
                        }
                        _ => return Err(Dterr::BadFormat),
                    }
                    prefix = None;
                    decoded = Decoded::Date;
                } else if time_only {
                    // DecodeTimeOnly: a number is a time, unless it leads a date.
                    let point = text.find('.');
                    let leads_date =
                        i == 0 && fields.len() >= 2 && fields[fields.len() - 1].kind == Kind::Date;
                    tmask = match point {
                        Some(_) if leads_date => {
                            decode_date(text, fmask, &mut tm, &mut is2digits, cx.order)?
                        }
                        Some(p) if p > 2 => {
                            decode_number_field(text, fmask | mask::DATE, &mut tm, &mut is2digits)?
                        }
                        Some(_) => return Err(Dterr::BadFormat),
                        None if text.len() > 4 => {
                            decode_number_field(text, fmask | mask::DATE, &mut tm, &mut is2digits)?
                        }
                        None => decode_number(
                            text,
                            false,
                            fmask | mask::DATE,
                            &mut tm,
                            &mut is2digits,
                            cx.order,
                        )?,
                    };
                } else {
                    let flen = text.len();
                    let point = text.find('.');
                    tmask = if point.is_some() && fmask & mask::DATE == 0 {
                        decode_date(text, fmask, &mut tm, &mut is2digits, cx.order)?
                    } else if point.is_some_and(|p| p > 2)
                        || (flen >= 6 && (fmask & mask::DATE == 0 || fmask & mask::TIME == 0))
                    {
                        // Several digits before a point, or ISO 8601's run of digits.
                        decode_number_field(text, fmask, &mut tm, &mut is2digits)?
                    } else {
                        decode_number(text, text_month, fmask, &mut tm, &mut is2digits, cx.order)?
                    };
                }
            }
            Kind::String | Kind::Special => {
                if let Some(abbrev) = abbreviations().get(text) {
                    match *abbrev {
                        Abbrev::Fixed { offset, dst } => {
                            zone = Zone::Offset(offset);
                            tmask = if dst { mask::DTZ | mask::TZ } else { mask::TZ };
                        }
                        Abbrev::Zone(named) => {
                            zone = Zone::Named(named);
                            tmask = mask::TZ;
                        }
                    }
                } else {
                    let Some(token) = special(text) else {
                        let named = named_zone(text).ok_or(Dterr::BadFormat)?;
                        zone = Zone::Named(named);
                        if fmask & mask::TZ != 0 {
                            return Err(Dterr::BadFormat);
                        }
                        fmask |= mask::TZ;
                        continue;
                    };
                    tmask = match token {
                        Token::Ignore => continue,
                        Token::Reserved(word) => {
                            if time_only && !matches!(word, Reserved::Now | Reserved::Zulu) {
                                return Err(Dterr::BadFormat);
                            }
                            match word {
                                Reserved::Now => {
                                    let now = cx.now();
                                    let local = now + i64::from(cx.offset_at(now)) * USECS_PER_SEC;
                                    set_local(&mut tm, local);
                                    zone = Zone::Offset(cx.offset_at(now));
                                    decoded = Decoded::Date;
                                    mask::DATE | mask::TIME | mask::TZ
                                }
                                Reserved::Today | Reserved::Tomorrow | Reserved::Yesterday => {
                                    let now = cx.now();
                                    let local = now + i64::from(cx.offset_at(now)) * USECS_PER_SEC;
                                    let shift = match word {
                                        Reserved::Tomorrow => 1,
                                        Reserved::Yesterday => -1,
                                        _ => 0,
                                    };
                                    let day = local.div_euclid(USECS_PER_DAY)
                                        + i64::from(UNIX_EPOCH_JDATE)
                                        + shift;
                                    (tm.year, tm.month, tm.day) = j2date(day);
                                    decoded = Decoded::Date;
                                    mask::DATE
                                }
                                Reserved::Zulu => {
                                    (tm.hour, tm.minute, tm.second) = (0, 0, 0);
                                    zone = Zone::Offset(0);
                                    decoded = Decoded::Date;
                                    mask::TIME | mask::TZ
                                }
                                Reserved::Epoch => {
                                    decoded = Decoded::Epoch;
                                    mask::DATE | mask::TIME | mask::TZ
                                }
                                Reserved::Late => {
                                    decoded = Decoded::Late;
                                    mask::DATE | mask::TIME | mask::TZ
                                }
                                Reserved::Early => {
                                    decoded = Decoded::Early;
                                    mask::DATE | mask::TIME | mask::TZ
                                }
                            }
                        }
                        Token::Month(month) => {
                            // A numeric month already read was the day.
                            let mut t = mask::MONTH;
                            if fmask & mask::MONTH != 0
                                && !text_month
                                && fmask & mask::DAY == 0
                                && (1..=31).contains(&tm.month)
                            {
                                tm.day = tm.month;
                                t = mask::DAY;
                            }
                            text_month = true;
                            tm.month = month;
                            t
                        }
                        Token::DstModifier => {
                            dst_modifier = true;
                            match zone {
                                Zone::Offset(offset) => zone = Zone::Offset(offset + 3600),
                                _ => return Err(Dterr::BadFormat),
                            }
                            mask::DTZMOD | mask::DTZ
                        }
                        Token::AmPm(pm) => {
                            meridian = Some(pm);
                            mask::AMPM
                        }
                        Token::AdBc(is_bc) => {
                            bc = is_bc;
                            mask::ADBC
                        }
                        Token::Dow => mask::DOW,
                        Token::Units(unit) => {
                            if prefix.is_some() {
                                return Err(Dterr::BadFormat);
                            }
                            prefix = Some(Token::Units(unit));
                            0
                        }
                        Token::IsoTime => {
                            if !time_only && fmask & mask::DATE != mask::DATE {
                                return Err(Dterr::BadFormat);
                            }
                            if prefix.is_some() {
                                return Err(Dterr::BadFormat);
                            }
                            prefix = Some(Token::IsoTime);
                            0
                        }
                    };
                }
            }
        }
        if tmask & fmask != 0 {
            return Err(Dterr::BadFormat);
        }
        fmask |= tmask;
    }
    if prefix.is_some() {
        return Err(Dterr::BadFormat);
    }
    if decoded == Decoded::Date {
        validate_date(fmask, julian, is2digits, bc, &mut tm)?;
        if let Some(pm) = meridian {
            if tm.hour > 12 {
                return Err(Dterr::FieldOverflow);
            }
            if !pm && tm.hour == 12 {
                tm.hour = 0;
            } else if pm && tm.hour != 12 {
                tm.hour += 12;
            }
        }
        if time_only {
            if time_overflows(&tm) {
                return Err(Dterr::FieldOverflow);
            }
            if fmask & mask::TIME != mask::TIME {
                return Err(Dterr::BadFormat);
            }
        } else if fmask & mask::DATE != mask::DATE {
            return Err(Dterr::BadFormat);
        }
        if dst_modifier && !matches!(zone, Zone::Offset(_)) {
            return Err(Dterr::BadFormat);
        }
    }
    Ok((decoded, tm, zone))
}

/// `tm`'s fields from a local time in microseconds since 1970.
fn set_local(tm: &mut Tm, local: i64) {
    let day = local.div_euclid(USECS_PER_DAY);
    let time = local.rem_euclid(USECS_PER_DAY);
    (tm.year, tm.month, tm.day) = j2date(day + i64::from(UNIX_EPOCH_JDATE));
    tm.hour = (time / USECS_PER_HOUR) as i32;
    tm.minute = (time / USECS_PER_MINUTE % 60) as i32;
    tm.second = (time / USECS_PER_SEC % 60) as i32;
    tm.usec = time % USECS_PER_SEC;
}

/// tm2timestamp without a zone: the local time in microseconds since 1970.
fn local_micros(tm: &Tm) -> Option<i64> {
    let day = date2j(tm.year, tm.month, tm.day) - i64::from(UNIX_EPOCH_JDATE);
    day.checked_mul(USECS_PER_DAY)?.checked_add(time_of(tm))
}

/// DetermineTimeZoneOffset: the offset, seconds east, `zone` has at local time `local`. An
/// ambiguous time takes the offset after the transition, a skipped one the offset before it, as
/// Postgres documents.
pub(crate) fn zone_offset<Z: TimeZone>(zone: &Z, local: i64) -> i32 {
    let Some(at) = chrono::DateTime::from_timestamp_micros(local).map(|t| t.naive_utc()) else {
        return 0;
    };
    use chrono::LocalResult;
    match zone.offset_from_local_datetime(&at) {
        LocalResult::Single(offset) => offset.fix().local_minus_utc(),
        LocalResult::Ambiguous(_, after) => after.fix().local_minus_utc(),
        LocalResult::None => zone
            .offset_from_utc_datetime(&(at - Duration::days(1)))
            .fix()
            .local_minus_utc(),
    }
}

/// A timestamp's range, Postgres's within Arrow's microseconds: Postgres's last years (past
/// 294247) are past i64.
pub(crate) fn valid_timestamp(micros: i64) -> bool {
    micros >= MIN_TIMESTAMP
}

/// timestamp_in: the local time of `text`, a zone in it ignored.
pub fn timestamp_in(text: &str, cx: &Context) -> Result<i64, Refusal> {
    let type_name = "timestamp";
    let fail = |e| refusal(e, text, type_name);
    let fields = parse_fields(text).map_err(fail)?;
    let (decoded, tm, _) = decode(&fields, cx, false).map_err(fail)?;
    match decoded {
        Decoded::Epoch => Ok(0),
        Decoded::Late => Ok(i64::MAX),
        Decoded::Early => Ok(i64::MIN),
        Decoded::Date => local_micros(&tm)
            .filter(|&v| valid_timestamp(v) && v != i64::MAX && v != i64::MIN)
            .ok_or_else(|| out_of_range("timestamp", text)),
    }
}

/// timestamptz_in: the instant of `text`, in microseconds since 1970: its zone, or the
/// session's (`cx.zone`) without one.
pub fn timestamptz_in(text: &str, cx: &Context) -> Result<i64, Refusal> {
    let type_name = "timestamp with time zone";
    let fail = |e| refusal(e, text, type_name);
    let fields = parse_fields(text).map_err(fail)?;
    let (decoded, tm, zone) = decode(&fields, cx, false).map_err(fail)?;
    match decoded {
        Decoded::Epoch => Ok(0),
        Decoded::Late => Ok(i64::MAX),
        Decoded::Early => Ok(i64::MIN),
        Decoded::Date => {
            let local = local_micros(&tm).ok_or_else(|| out_of_range("timestamp", text))?;
            let offset = match zone {
                Zone::Offset(offset) => offset,
                Zone::Named(named) => zone_offset(&named, local),
                Zone::Session => match &cx.zone {
                    Some(session) => zone_offset(session, local),
                    None => 0,
                },
            };
            local
                .checked_sub(i64::from(offset) * USECS_PER_SEC)
                .filter(|&v| valid_timestamp(v) && v != i64::MAX && v != i64::MIN)
                .ok_or_else(|| out_of_range("timestamp", text))
        }
    }
}

fn out_of_range(what: &str, text: &str) -> Refusal {
    Refusal::new("22008", format!("{what} out of range: \"{text}\"")).literal(text)
}

/// date_in: the day of `text`, in days since 1970; a time in it is ignored.
pub fn date_in(text: &str, cx: &Context) -> Result<i32, Refusal> {
    let fail = |e| refusal(e, text, "date");
    let fields = parse_fields(text).map_err(fail)?;
    let (decoded, tm, _) = decode(&fields, cx, false).map_err(fail)?;
    let (year, month, day) = match decoded {
        Decoded::Late => return Ok(i32::MAX),
        Decoded::Early => return Ok(i32::MIN),
        Decoded::Epoch => (1970, 1, 1),
        Decoded::Date => (tm.year, tm.month, tm.day),
    };
    match date_days(year, month, day) {
        Some(days) => Ok(days),
        None => Err(out_of_range("date", text)),
    }
}

/// IS_VALID_JULIAN: a year and month the Julian-day routines compute without overflow.
pub(crate) fn valid_julian(year: i32, month: i32) -> bool {
    (year > -4713 || (year == -4713 && month >= 11))
        && (year < 5_874_898 || (year == 5_874_898 && month < 6))
}

/// IS_VALID_DATE of days since 1970.
pub(crate) fn valid_date(days: i32) -> bool {
    (0..DATE_END_JULIAN).contains(&(i64::from(days) + i64::from(UNIX_EPOCH_JDATE)))
}

/// A date in Postgres's range (IS_VALID_JULIAN, IS_VALID_DATE), in days since 1970.
pub(crate) fn date_days(year: i32, month: i32, day: i32) -> Option<i32> {
    let julian = date2j(year, month, day);
    (valid_julian(year, month) && (0..DATE_END_JULIAN).contains(&julian))
        .then(|| (julian - i64::from(UNIX_EPOCH_JDATE)) as i32)
}

/// time_in: the time of day of `text`, in microseconds since midnight; a date or zone in it is
/// ignored.
pub fn time_in(text: &str, cx: &Context) -> Result<i64, Refusal> {
    let type_name = "time";
    let fail = |e| refusal(e, text, type_name);
    let fields = parse_fields(text).map_err(fail)?;
    let (decoded, tm, _) = decode(&fields, cx, true).map_err(fail)?;
    match decoded {
        Decoded::Date => Ok(time_of(&tm)),
        _ => Err(fail(Dterr::BadFormat)),
    }
}

/// timetz_in: the time of day of `text`, in microseconds since midnight, and its zone in seconds
/// west of UTC, as Postgres keeps it. A zone name's offset is the one on the date the input gives
/// (DecodeTimeOnly refuses one without a date: `04:05 Asia/Taipei`); without a zone, the
/// session's on that date, or on today's.
pub fn timetz_in(text: &str, cx: &Context) -> Result<(i64, i32), Refusal> {
    let type_name = "time with time zone";
    let fail = |e| refusal(e, text, type_name);
    let fields = parse_fields(text).map_err(fail)?;
    let (decoded, mut tm, zone) = decode(&fields, cx, true).map_err(fail)?;
    if decoded != Decoded::Date {
        return Err(fail(Dterr::BadFormat));
    }
    let time = time_of(&tm);
    // A date ahead of the time sets tm's; without one its month is still 0.
    let dated = tm.month != 0;
    let east = match zone {
        Zone::Offset(offset) => offset,
        Zone::Named(_) if !dated => return Err(fail(Dterr::BadFormat)),
        Zone::Named(named) => zone_offset(
            &named,
            local_micros(&tm).ok_or_else(|| fail(Dterr::FieldOverflow))?,
        ),
        Zone::Session => {
            if !dated {
                let now = cx.now();
                let (time, offset) = (tm, cx.offset_at(now));
                set_local(&mut tm, now + i64::from(offset) * USECS_PER_SEC);
                (tm.hour, tm.minute, tm.second, tm.usec) =
                    (time.hour, time.minute, time.second, time.usec);
            }
            match (&cx.zone, local_micros(&tm)) {
                (Some(session), Some(local)) => zone_offset(session, local),
                _ => 0,
            }
        }
    };
    Ok((time, -east))
}

/// time_timetz: `time` in the session's zone, at its offset on today's date there.
pub fn time_timetz(time: i64, cx: &Context) -> (i64, i32) {
    let now = cx.now();
    let today = (now + i64::from(cx.offset_at(now)) * USECS_PER_SEC).div_euclid(USECS_PER_DAY);
    let east = (cx.zone.as_ref()).map_or(0, |zone| zone_offset(zone, today * USECS_PER_DAY + time));
    (time, -east)
}

/// timestamptz_timetz: the time of day of `utc` in the session's zone, and that zone's offset
/// then; none of ±infinity, which Postgres makes NULL.
pub fn timestamptz_timetz(utc: i64, cx: &Context) -> Option<(i64, i32)> {
    if utc == i64::MIN || utc == i64::MAX {
        return None;
    }
    let east = cx.offset_at(utc);
    let local = utc + i64::from(east) * USECS_PER_SEC;
    Some((local.rem_euclid(USECS_PER_DAY), -east))
}

/// time_out: `04:05:06`, `04:05:06.5`, `24:00:00`, of microseconds since midnight.
pub fn time_text(micros: i64) -> String {
    let seconds = micros / USECS_PER_SEC;
    let mut text = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    let fraction = micros % USECS_PER_SEC;
    if fraction != 0 {
        let digits = format!("{fraction:06}");
        text.push('.');
        text.push_str(digits.trim_end_matches('0'));
    }
    text
}

/// DecodeInterval's units (deltatktbl), compared on their first 10 characters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntervalUnit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Year,
    Decade,
    Century,
    Millennium,
    /// A unit Postgres knows but an interval cannot take (`quarter`, `timezone`).
    Other,
}

fn interval_unit(word: &str) -> Option<IntervalUnit> {
    use IntervalUnit::*;
    let word = word.get(..10).unwrap_or(word);
    Some(match word {
        "c" | "cent" | "centuries" | "century" => Century,
        "d" | "day" | "days" => Day,
        "dec" | "decade" | "decades" | "decs" => Decade,
        "h" | "hour" | "hours" | "hr" | "hrs" => Hour,
        "m" | "min" | "mins" | "minute" | "minutes" => Minute,
        "microsecon" | "us" | "usec" | "useconds" | "usecs" => Microsecond,
        "mil" | "millennia" | "millennium" | "mils" => Millennium,
        "millisecon" | "ms" | "msec" | "msecs" | "mseconds" => Millisecond,
        "mon" | "mons" | "month" | "months" => Month,
        "s" | "sec" | "second" | "seconds" | "secs" => Second,
        "w" | "week" | "weeks" => Week,
        "y" | "year" | "years" | "yr" | "yrs" => Year,
        "qtr" | "quarter" | "timezone" | "timezone_h" | "timezone_m" => Other,
        _ => return None,
    })
}

/// The fields extract and date_part take (extract.rs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatePart {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
    Decade,
    Century,
    Millennium,
    Timezone,
    TimezoneHour,
    TimezoneMinute,
    Dow,
    IsoDow,
    Doy,
    IsoYear,
    Julian,
    Epoch,
    /// A reserved word but epoch (`now`, `infinity`): a unit no type has.
    Reserved,
}

/// The field `lowunits` names, as extract reads it: DecodeUnits, then DecodeSpecial. None for a
/// word that is neither a unit nor a reserved word, which Postgres does not recognize.
pub fn date_part(lowunits: &str) -> Option<DatePart> {
    use DatePart::*;
    if let Some(unit) = decode_units(lowunits) {
        return Some(unit);
    }
    let word = lowunits.get(..10).unwrap_or(lowunits);
    match special(lowunits)? {
        Token::Reserved(self::Reserved::Epoch) => Some(Epoch),
        Token::Reserved(_) => Some(Reserved),
        Token::Units(Unit::Julian) => Some(Julian),
        // deltatktbl took d, h, m, s and y.
        Token::Units(Unit::Other) => match word {
            "dow" => Some(Dow),
            "doy" => Some(Doy),
            "isodow" => Some(IsoDow),
            "isoyear" => Some(IsoYear),
            "mm" => Some(Minute),
            _ => None,
        },
        _ => None,
    }
}

/// DecodeUnits: the unit `lowunits` names in deltatktbl, which date_trunc takes.
pub fn decode_units(lowunits: &str) -> Option<DatePart> {
    use DatePart::*;
    let word = lowunits.get(..10).unwrap_or(lowunits);
    let other = match word {
        "qtr" | "quarter" => Some(Quarter),
        "timezone" => Some(Timezone),
        "timezone_h" => Some(TimezoneHour),
        "timezone_m" => Some(TimezoneMinute),
        _ => None,
    };
    if other.is_some() {
        return other;
    }
    interval_unit(lowunits).map(|unit| match unit {
        IntervalUnit::Microsecond => Microsecond,
        IntervalUnit::Millisecond => Millisecond,
        IntervalUnit::Second => Second,
        IntervalUnit::Minute => Minute,
        IntervalUnit::Hour => Hour,
        IntervalUnit::Day => Day,
        IntervalUnit::Week => Week,
        IntervalUnit::Month => Month,
        IntervalUnit::Year => Year,
        IntervalUnit::Decade => Decade,
        IntervalUnit::Century => Century,
        IntervalUnit::Millennium => Millennium,
        IntervalUnit::Other => unreachable!("matched above"),
    })
}

/// struct pg_itm_in: an interval as DecodeInterval accumulates it.
#[derive(Clone, Copy, Debug, Default)]
struct Itm {
    usec: i64,
    days: i32,
    months: i32,
    years: i32,
}

impl Itm {
    fn add_usec(&mut self, usec: i64) -> Result<(), Dterr> {
        self.usec = self.usec.checked_add(usec).ok_or(Dterr::FieldOverflow)?;
        Ok(())
    }

    /// AdjustFractMicroseconds.
    fn fract_usec(&mut self, fraction: f64, scale: i64) -> Result<(), Dterr> {
        if fraction == 0.0 {
            return Ok(());
        }
        let value = fraction * scale as f64;
        let whole = value as i64;
        self.add_usec(whole + (value - whole as f64).round_ties_even() as i64)
    }

    /// AdjustMicroseconds.
    fn usecs(&mut self, value: i64, fraction: f64, scale: i64) -> Result<(), Dterr> {
        self.add_usec(value.checked_mul(scale).ok_or(Dterr::FieldOverflow)?)?;
        self.fract_usec(fraction, scale)
    }

    /// AdjustDays.
    fn days(&mut self, value: i64, multiplier: i32) -> Result<(), Dterr> {
        let value = i32::try_from(value).map_err(|_| Dterr::FieldOverflow)?;
        let days = value.checked_mul(multiplier).ok_or(Dterr::FieldOverflow)?;
        self.days = self.days.checked_add(days).ok_or(Dterr::FieldOverflow)?;
        Ok(())
    }

    /// AdjustFractDays.
    fn fract_days(&mut self, fraction: f64, scale: f64) -> Result<(), Dterr> {
        if fraction == 0.0 {
            return Ok(());
        }
        let value = fraction * scale;
        let extra = value as i32;
        self.days = self.days.checked_add(extra).ok_or(Dterr::FieldOverflow)?;
        self.fract_usec(value - f64::from(extra), USECS_PER_DAY)
    }

    /// AdjustMonths.
    fn months(&mut self, value: i64) -> Result<(), Dterr> {
        let value = i32::try_from(value).map_err(|_| Dterr::FieldOverflow)?;
        self.months = self.months.checked_add(value).ok_or(Dterr::FieldOverflow)?;
        Ok(())
    }

    /// AdjustYears and AdjustFractYears.
    fn years(&mut self, value: i64, fraction: f64, scale: i32) -> Result<(), Dterr> {
        let value = i32::try_from(value).map_err(|_| Dterr::FieldOverflow)?;
        let years = value.checked_mul(scale).ok_or(Dterr::FieldOverflow)?;
        self.years = self.years.checked_add(years).ok_or(Dterr::FieldOverflow)?;
        let extra = (fraction * f64::from(scale) * 12.0).round_ties_even() as i32;
        self.months = self.months.checked_add(extra).ok_or(Dterr::FieldOverflow)?;
        Ok(())
    }
}

/// DecodeTimeForInterval: `hh:mm[:ss[.fff]]` with no limit on hours, in microseconds.
/// An interval typmod's fields (INTERVAL_MASK, intervaltypmodin): the fields a value of the type
/// keeps, and the unit a bare number is in.
pub mod field {
    pub const MONTH: i64 = 1 << 1;
    pub const YEAR: i64 = 1 << 2;
    pub const DAY: i64 = 1 << 3;
    pub const HOUR: i64 = 1 << 10;
    pub const MINUTE: i64 = 1 << 11;
    pub const SECOND: i64 = 1 << 12;
    pub const ALL: i64 = 0x7fff;
}

/// DecodeTimeForInterval: `h:m[:s[.f]]` as µs; `m:s` where the interval's fields are MINUTE TO
/// SECOND (`range`).
fn interval_time(s: &str, range: i64) -> Result<i64, Dterr> {
    let mut tm = Tm::default();
    decode_time(s, &mut tm)?;
    if range == field::MINUTE | field::SECOND && s.matches(':').count() == 1 && !s.contains('.') {
        (tm.hour, tm.minute, tm.second) = (0, tm.hour, tm.minute);
    }
    i64::from(tm.hour)
        .checked_mul(USECS_PER_HOUR)
        .and_then(|v| v.checked_add(i64::from(tm.minute) * USECS_PER_MINUTE))
        .and_then(|v| v.checked_add(i64::from(tm.second) * USECS_PER_SEC + tm.usec))
        .ok_or(Dterr::FieldOverflow)
}

/// DecodeInterval: Postgres's interval syntax (`1 year 2 mons 3 days 04:05:06.7`, `@ 1 day ago`,
/// `1-2`, `3 4:05:06`); `sql_standard` applies a leading `-` to every field. A bare number is in
/// the last of the type's fields `range` (field), seconds for all of them.
fn decode_interval(
    fields: &[Field],
    sql_standard: bool,
    range: i64,
) -> Result<Result<Itm, bool>, Dterr> {
    use field::*;
    let bare = match range {
        YEAR => IntervalUnit::Year,
        MONTH => IntervalUnit::Month,
        r if r == YEAR | MONTH => IntervalUnit::Month,
        DAY => IntervalUnit::Day,
        r if r == HOUR || r == DAY | HOUR => IntervalUnit::Hour,
        r if r == MINUTE || r == HOUR | MINUTE || r == DAY | HOUR | MINUTE => IntervalUnit::Minute,
        _ => IntervalUnit::Second,
    };
    let mut itm = Itm::default();
    let mut force_negative = false;
    if sql_standard && fields.first().is_some_and(|f| f.text.starts_with('-')) {
        force_negative = !fields[1..].iter().any(|f| f.text.starts_with(['-', '+']));
    }
    let mut fmask = 0u32;
    let mut unit: Option<IntervalUnit> = None;
    let mut parsing_unit = false;
    let mut before = false;
    let n = fields.len();
    for i in (0..n).rev() {
        let field = &fields[i];
        let text = field.text.as_str();
        let tmask;
        let mut kind = field.kind;
        if kind == Kind::Tz && text[1..].contains(':') {
            if let Ok(mut usec) = interval_time(&text[1..], range) {
                if text.starts_with('-') {
                    usec = -usec;
                }
                if force_negative && usec > 0 {
                    usec = -usec;
                }
                if fmask & mask::TIME != 0 {
                    return Err(Dterr::BadFormat);
                }
                itm.usec = usec;
                fmask |= mask::TIME;
                unit = Some(IntervalUnit::Day);
                parsing_unit = false;
                continue;
            }
            kind = Kind::Number;
        }
        match kind {
            Kind::Time => {
                let mut usec = interval_time(text, range)?;
                if force_negative && usec > 0 {
                    usec = -usec;
                }
                itm.usec = usec;
                tmask = mask::TIME;
                unit = Some(IntervalUnit::Day);
                parsing_unit = false;
            }
            Kind::Tz | Kind::Date | Kind::Number => {
                let current = unit.unwrap_or(bare);
                let (mut value, rest) = leading_int(text)?;
                let mut fval;
                let mut current = current;
                if let Some(months) = rest.strip_prefix('-') {
                    let (mut months, rest) = leading_i32(months)?;
                    if !(0..12).contains(&months) {
                        return Err(Dterr::FieldOverflow);
                    }
                    if !rest.is_empty() {
                        return Err(Dterr::BadFormat);
                    }
                    current = IntervalUnit::Month;
                    if text.starts_with('-') {
                        months = -months;
                    }
                    value = value
                        .checked_mul(12)
                        .and_then(|v| v.checked_add(i64::from(months)))
                        .ok_or(Dterr::FieldOverflow)?;
                    fval = 0.0;
                } else if rest.starts_with('.') {
                    fval = fraction(rest)?;
                    if text.starts_with('-') {
                        fval = -fval;
                    }
                } else if rest.is_empty() {
                    fval = 0.0;
                } else {
                    return Err(Dterr::BadFormat);
                }
                if force_negative {
                    if value > 0 {
                        value = -value;
                    }
                    if fval > 0.0 {
                        fval = -fval;
                    }
                }
                use IntervalUnit::*;
                tmask = match current {
                    Microsecond => {
                        itm.usecs(value, fval, 1)?;
                        mask::MICROSECOND
                    }
                    Millisecond => {
                        itm.usecs(value, fval, 1000)?;
                        mask::MILLISECOND
                    }
                    Second => {
                        itm.usecs(value, fval, USECS_PER_SEC)?;
                        if fval == 0.0 {
                            mask::SECOND
                        } else {
                            mask::ALL_SECONDS
                        }
                    }
                    Minute => {
                        itm.usecs(value, fval, USECS_PER_MINUTE)?;
                        mask::MINUTE
                    }
                    Hour => {
                        itm.usecs(value, fval, USECS_PER_HOUR)?;
                        unit = Some(Day);
                        mask::HOUR
                    }
                    Day => {
                        itm.days(value, 1)?;
                        itm.fract_usec(fval, USECS_PER_DAY)?;
                        mask::DAY
                    }
                    Week => {
                        itm.days(value, 7)?;
                        itm.fract_days(fval, 7.0)?;
                        mask::WEEK
                    }
                    Month => {
                        itm.months(value)?;
                        itm.fract_days(fval, DAYS_PER_MONTH)?;
                        mask::MONTH
                    }
                    Year => {
                        itm.years(value, fval, 1)?;
                        mask::YEAR
                    }
                    Decade => {
                        itm.years(value, fval, 10)?;
                        mask::DECADE
                    }
                    Century => {
                        itm.years(value, fval, 100)?;
                        mask::CENTURY
                    }
                    Millennium => {
                        itm.years(value, fval, 1000)?;
                        mask::MILLENNIUM
                    }
                    Other => return Err(Dterr::BadFormat),
                };
                if current != Hour {
                    unit = Some(current);
                }
                parsing_unit = false;
            }
            Kind::String | Kind::Special => {
                if parsing_unit {
                    return Err(Dterr::BadFormat);
                }
                if let Some(u) = interval_unit(text) {
                    unit = Some(u);
                    parsing_unit = true;
                    continue;
                }
                match text {
                    "ago" => {
                        if i != n - 1 {
                            return Err(Dterr::BadFormat);
                        }
                        before = true;
                        continue;
                    }
                    "@" => continue,
                    "infinity" | "+infinity" | "-infinity" => {
                        if i != n - 1 || n != 1 {
                            return Err(Dterr::BadFormat);
                        }
                        return Ok(Err(text != "-infinity"));
                    }
                    _ => {
                        if special(text) == Some(Token::Ignore) {
                            continue;
                        }
                        return Err(Dterr::BadFormat);
                    }
                }
            }
        }
        if tmask & fmask != 0 {
            return Err(Dterr::BadFormat);
        }
        fmask |= tmask;
    }
    if fmask == 0 || parsing_unit {
        return Err(Dterr::BadFormat);
    }
    if before {
        itm.usec = itm.usec.checked_neg().ok_or(Dterr::FieldOverflow)?;
        itm.days = itm.days.checked_neg().ok_or(Dterr::FieldOverflow)?;
        itm.months = itm.months.checked_neg().ok_or(Dterr::FieldOverflow)?;
        itm.years = itm.years.checked_neg().ok_or(Dterr::FieldOverflow)?;
    }
    Ok(Ok(itm))
}

/// DecodeISO8601Interval: `P1Y2M3DT4H5M6S`, `P1W`, or the alternative `P0001-02-03T04:05:06`.
fn decode_iso_interval(text: &str) -> Result<Itm, Dterr> {
    let mut itm = Itm::default();
    let s = text.trim();
    let mut s = s.strip_prefix(['P', 'p']).ok_or(Dterr::BadFormat)?;
    if s.is_empty() {
        return Err(Dterr::BadFormat);
    }
    let mut in_time = false;
    let mut seen_any = false;
    while !s.is_empty() {
        if let Some(rest) = s.strip_prefix(['T', 't']) {
            if in_time {
                return Err(Dterr::BadFormat);
            }
            in_time = true;
            s = rest;
            continue;
        }
        // A signed number with an optional fraction, then its designator.
        let end = s
            .char_indices()
            .find(|&(i, c)| !(c.is_ascii_digit() || c == '.' || (i == 0 && matches!(c, '+' | '-'))))
            .map_or(s.len(), |(i, _)| i);
        if end == 0 {
            return Err(Dterr::BadFormat);
        }
        let number: f64 = s[..end].parse().map_err(|_| Dterr::BadFormat)?;
        let value = number.trunc() as i64;
        let fval = number - number.trunc();
        let designator = s[end..].chars().next();
        let rest = designator.map_or("", |d| &s[end + d.len_utf8()..]);
        match (in_time, designator.map(|d| d.to_ascii_uppercase())) {
            (false, Some('Y')) => itm.years(value, fval, 1)?,
            (false, Some('M')) => {
                itm.months(value)?;
                itm.fract_days(fval, DAYS_PER_MONTH)?;
            }
            (false, Some('W')) => {
                itm.days(value, 7)?;
                itm.fract_days(fval, 7.0)?;
            }
            (false, Some('D')) => {
                itm.days(value, 1)?;
                itm.fract_usec(fval, USECS_PER_DAY)?;
            }
            (true, Some('H')) => itm.usecs(value, fval, USECS_PER_HOUR)?,
            (true, Some('M')) => itm.usecs(value, fval, USECS_PER_MINUTE)?,
            (true, Some('S')) => itm.usecs(value, fval, USECS_PER_SEC)?,
            (false, Some('-')) | (false, None) if !seen_any => {
                // The alternative format: years-months-days.
                let (date, time) = match s.find(['T', 't']) {
                    Some(t) => (&s[..t], Some(&s[t + 1..])),
                    None => (s, None),
                };
                let parts: Vec<&str> = date.split('-').collect();
                let numbers = parts
                    .iter()
                    .map(|p| p.parse::<i64>().map_err(|_| Dterr::BadFormat))
                    .collect::<Result<Vec<_>, _>>()?;
                let [years, months, days] = numbers[..] else {
                    return Err(Dterr::BadFormat);
                };
                itm.years(years, 0.0, 1)?;
                itm.months(months)?;
                itm.days(days, 1)?;
                if let Some(time) = time {
                    itm.add_usec(interval_time(time, field::ALL)?)?;
                }
                return Ok(itm);
            }
            _ => return Err(Dterr::BadFormat),
        }
        seen_any = true;
        s = rest;
    }
    Ok(itm)
}

/// interval_in: `text` as an interval of months, days and nanoseconds; `sql_standard` when
/// IntervalStyle is sql_standard, `range` the type's fields (field). Postgres 17's ±infinity are
/// INTERVAL_INFINITY and INTERVAL_MINUS_INFINITY.
pub fn interval_in(
    text: &str,
    sql_standard: bool,
    range: i64,
) -> Result<IntervalMonthDayNano, Refusal> {
    let fail = |e| match e {
        Dterr::FieldOverflow => refusal(Dterr::IntervalOverflow, text, "interval"),
        e => refusal(e, text, "interval"),
    };
    let decoded =
        match parse_fields(text).and_then(|fields| decode_interval(&fields, sql_standard, range)) {
            Err(Dterr::BadFormat) => decode_iso_interval(text).map(Ok),
            other => other,
        }
        .map_err(fail)?;
    let itm = match decoded {
        Ok(itm) => itm,
        Err(true) => return Ok(INTERVAL_INFINITY),
        Err(false) => return Ok(INTERVAL_MINUS_INFINITY),
    };
    let out_of_range = || Refusal::new("22008", "interval out of range");
    let months = itm
        .years
        .checked_mul(12)
        .and_then(|m| m.checked_add(itm.months))
        .ok_or_else(out_of_range)?;
    let nanoseconds = itm.usec.checked_mul(1000).ok_or_else(out_of_range)?;
    let interval = IntervalMonthDayNano {
        months,
        days: itm.days,
        nanoseconds,
    };
    if interval == INTERVAL_INFINITY || interval == INTERVAL_MINUS_INFINITY {
        return Err(out_of_range());
    }
    Ok(interval)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(text: &str) -> Result<String, String> {
        let cx = Context {
            now: Some(0),
            ..Context::default()
        };
        timestamp_in(text, &cx)
            .map(|v| match v {
                i64::MAX => "infinity".to_owned(),
                i64::MIN => "-infinity".to_owned(),
                v => chrono::DateTime::from_timestamp_micros(v)
                    .unwrap()
                    .naive_utc()
                    .format("%Y-%m-%d %H:%M:%S%.f")
                    .to_string(),
            })
            .map_err(|e| format!("{} {}", e.code, e))
    }

    #[test]
    fn dates_and_times_are_read_in_postgres_spellings() {
        for (text, want) in [
            ("2021-01-01 10:00", "2021-01-01 10:00:00"),
            ("2021-01-01T10:00:00", "2021-01-01 10:00:00"),
            ("Jan 5, 2021", "2021-01-05 00:00:00"),
            ("20210102", "2021-01-02 00:00:00"),
            ("20210102 101112", "2021-01-02 10:11:12"),
            ("2021-01-01 10:00:00.5-08", "2021-01-01 10:00:00.500"),
            ("epoch", "1970-01-01 00:00:00"),
            ("1/2/2021", "2021-01-02 00:00:00"),
            ("05-jan-21", "2021-01-05 00:00:00"),
            ("2021-01-01 10:00 PM", "2021-01-01 22:00:00"),
            ("2021-01-01 12:30 am", "2021-01-01 00:30:00"),
            ("2021.005", "2021-01-05 00:00:00"),
            ("J2459216", "2021-01-01 00:00:00"),
            ("Sunday, January 3 2021 04:05", "2021-01-03 04:05:00"),
            ("2021-01-01 America/New_York", "2021-01-01 00:00:00"),
            ("01-02-99", "1999-01-02 00:00:00"),
            ("2021-01-01 24:00:00", "2021-01-02 00:00:00"),
            ("infinity", "infinity"),
        ] {
            assert_eq!(ts(text).as_deref(), Ok(want), "{text}");
        }
        for (text, code) in [
            ("garbage", "22007"),
            ("2021-13-01", "22008"),
            ("2021-02-30", "22008"),
            ("2021-01-01 25:00", "22008"),
            ("2021-01-01 10:00 Nowhere/Zone", "22023"),
            ("10:00", "22007"),
            ("2021-01-01 +16", "22009"),
            ("99-01-01", "22008"),
        ] {
            let got = ts(text).unwrap_err();
            assert!(got.starts_with(code), "{text}: {got}");
        }
    }

    #[test]
    fn dates_follow_the_datestyle_order_and_bc() {
        let cx = |order| Context {
            order,
            ..Context::default()
        };
        let date = |text: &str, order| {
            date_in(text, &cx(order)).map(|d| {
                let (y, m, day) = j2date(i64::from(d) + i64::from(UNIX_EPOCH_JDATE));
                format!("{y}-{m:02}-{day:02}")
            })
        };
        assert_eq!(date("01/02/03", Order::Mdy).unwrap(), "2003-01-02");
        assert_eq!(date("01/02/03", Order::Dmy).unwrap(), "2003-02-01");
        assert_eq!(date("01/02/03", Order::Ymd).unwrap(), "2001-02-03");
        assert_eq!(date("0001-01-01 BC", Order::Mdy).unwrap(), "0-01-01");
        assert_eq!(date("2021-01-05 10:00", Order::Mdy).unwrap(), "2021-01-05");
        assert!(date("5874898-01-01", Order::Mdy).is_err());
    }

    // EncodeDateOnly past chrono's year 262142 and before 1 AD, in every DateStyle; date2timestamp
    // refuses what a timestamp cannot hold.
    #[test]
    fn dates_are_written_to_postgres_s_last_year() {
        let days = |text: &str| date_in(text, &Context::default()).unwrap();
        let (far, last, bc) = (
            days("300000-02-29"),
            days("5874897-12-31"),
            days("0044-03-15 BC"),
        );
        for (style, want) in [
            (
                "ISO, MDY",
                ["300000-02-29", "5874897-12-31", "0044-03-15 BC"],
            ),
            (
                "SQL, DMY",
                ["29/02/300000", "31/12/5874897", "15/03/0044 BC"],
            ),
            (
                "SQL, MDY",
                ["02/29/300000", "12/31/5874897", "03/15/0044 BC"],
            ),
            ("German", ["29.02.300000", "31.12.5874897", "15.03.0044 BC"]),
            (
                "Postgres, DMY",
                ["29-02-300000", "31-12-5874897", "15-03-0044 BC"],
            ),
            (
                "Postgres, MDY",
                ["02-29-300000", "12-31-5874897", "03-15-0044 BC"],
            ),
        ] {
            let got = [far, last, bc].map(|d| date_text(d, style));
            assert_eq!(got, want, "{style}");
        }
        assert_eq!(
            date_timestamp(days("2000-01-01")).ok(),
            Some(946_684_800_000_000)
        );
        assert!(date_timestamp(days("294248-01-01")).is_err());
        assert!(date_timestamp(far).is_err());
        assert_eq!(date_timestamp(i32::MAX).ok(), Some(i64::MAX));
        assert!(valid_date(last) && !valid_date(last + 1));
        assert!(valid_date(days("4714-11-24 BC")) && !valid_date(days("4714-11-24 BC") - 1));
    }

    #[test]
    fn zones_and_session_times_place_a_timestamptz() {
        let taipei: Tz = "Asia/Taipei".parse().unwrap();
        let cx = Context {
            zone: Some(taipei),
            ..Context::default()
        };
        let utc = |text| {
            chrono::DateTime::from_timestamp_micros(timestamptz_in(text, &cx).unwrap())
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S")
                .to_string()
        };
        assert_eq!(utc("2021-01-01 10:00"), "2021-01-01 02:00:00");
        assert_eq!(utc("2021-01-01 10:00+00"), "2021-01-01 10:00:00");
        assert_eq!(utc("2021-01-01 10:00 PST"), "2021-01-01 18:00:00");
        assert_eq!(
            utc("2021-07-01 10:00 America/New_York"),
            "2021-07-01 14:00:00"
        );
        // A skipped hour takes the offset before the jump, an ambiguous one the offset after.
        assert_eq!(
            utc("2021-03-14 02:30 America/New_York"),
            "2021-03-14 07:30:00"
        );
        assert_eq!(
            utc("2021-11-07 01:30 America/New_York"),
            "2021-11-07 06:30:00"
        );
    }

    #[test]
    fn times_and_intervals_are_read_as_postgres_reads_them() {
        let cx = Context::default();
        assert_eq!(time_in("04:05:06.5", &cx).unwrap(), 14_706_500_000);
        assert_eq!(
            time_in("4:05 PM", &cx).unwrap(),
            16 * USECS_PER_HOUR + 5 * USECS_PER_MINUTE
        );
        assert_eq!(time_in("allballs", &cx).unwrap(), 0);
        assert_eq!(time_in("040506", &cx).unwrap(), 14_706_000_000);
        assert!(time_in("2021-01-01", &cx).is_err());
        let interval = |text| {
            let i = interval_in(text, false, field::ALL).unwrap();
            (i.months, i.days, i.nanoseconds / 1000)
        };
        assert_eq!(interval("3 days 04:05:06.5"), (0, 3, 14_706_500_000));
        assert_eq!(interval("1 year 2 mons"), (14, 0, 0));
        assert_eq!(interval("@ 1 day ago"), (0, -1, 0));
        assert_eq!(interval("1.5 months"), (1, 15, 0));
        assert_eq!(interval("1-2"), (14, 0, 0));
        assert_eq!(interval("3 4:05:06"), (0, 3, 14_706_000_000));
        assert_eq!(interval("-1 +02:03"), (0, -1, 7_380_000_000));
        assert_eq!(interval("P1Y2M3DT4H5M6S"), (14, 3, 14_706_000_000));
        assert_eq!(interval("1 week"), (0, 7, 0));
        assert_eq!(interval("10"), (0, 0, 10_000_000));
        assert_eq!(
            interval_in("infinity", false, field::ALL).unwrap(),
            INTERVAL_INFINITY
        );
        assert_eq!(
            interval_in("-infinity", false, field::ALL).unwrap(),
            INTERVAL_MINUS_INFINITY
        );
        let i = interval_in("-1 2:03", true, field::ALL).unwrap();
        assert_eq!((i.days, i.nanoseconds / 1000), (-1, -7_380_000_000));
        assert_eq!(
            interval_in("1 fortnight", false, field::ALL)
                .unwrap_err()
                .code,
            "22007"
        );
        // A bare number in the last of the type's fields; `m:s` in MINUTE TO SECOND.
        let ranged = |text, range| interval_in(text, false, range).unwrap();
        let minute = 60_000_000_000;
        assert_eq!(ranged("5", field::MINUTE).nanoseconds, 5 * minute);
        assert_eq!(ranged("5", field::ALL).nanoseconds, 5_000_000_000);
        assert_eq!(ranged("2", field::YEAR).months, 24);
        assert_eq!(
            ranged("2", field::DAY | field::HOUR).nanoseconds,
            120 * minute
        );
        let m_s = field::MINUTE | field::SECOND;
        assert_eq!(ranged("1:30", m_s).nanoseconds, 90_000_000_000);
        assert_eq!(
            ranged("1:30", field::HOUR | field::MINUTE).nanoseconds,
            90 * minute
        );
    }
}
