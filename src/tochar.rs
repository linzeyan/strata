//! to_char of timestamps, timestamptz values, dates, times and intervals as Postgres 17's
//! formatting.c writes them (parse_format, DCH_to_char): its template patterns, the FM, TM, TH, th
//! and SP modifiers, quoted text and separators. DataFusion's to_char takes chrono's strftime
//! patterns (`%Y`), so `to_char(ts, 'YYYY-MM-DD')` printed the pattern back.
//!
//! A date is the timestamp at its midnight and a time the interval of it, as Postgres casts them
//! to call to_char; a timestamptz's fields are its local time in the zone SessionTimeZone gives it,
//! its TZ the zone's abbreviation then. TM's names are the C locale's: strata has no lc_time.

use std::sync::Arc;

use chrono::{DateTime, Offset, TimeZone};
use chrono_tz::OffsetName;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, IntervalMonthDayNanoType, IntervalUnit, Time64MicrosecondType, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion::common::{
    DataFusionError, Result as DfResult, ScalarValue, internal_err, plan_err,
};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::datemath::{finite_interval, interval_time};
use crate::datetime::date2j;
use crate::extract::{date2isoweek, date2isoyear, j2day, tm};
use crate::server::Refusal;

/// `to_char(x, format)` of the datetime types, in place of DataFusion's.
pub fn to_char() -> ScalarUDF {
    ScalarUDF::new_from_impl(ToChar {
        signature: Signature::user_defined(Volatility::Stable),
    })
}

/// Postgres's answer to `to_char(value, format)` of text that is not numeric's: an unknown
/// literal (strata's are text) could be any of to_char's types; text has none.
pub(crate) fn refusal(args: &[Expr]) -> DataFusionError {
    let literal = |e: &Expr| matches!(e, Expr::Literal(..));
    let refusal = if literal(&args[0]) {
        Refusal::new("42725", "function to_char(unknown, unknown) is not unique").hint(
            "Could not choose a best candidate function. You might need to add explicit type \
             casts.",
        )
    } else {
        let format = if literal(&args[1]) { "unknown" } else { "text" };
        Refusal::new(
            "42883",
            format!("function to_char(text, {format}) does not exist"),
        )
        .hint(
            "No function matches the given name and argument types. You might need to add \
             explicit type casts.",
        )
    };
    DataFusionError::External(Box::new(refusal))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ToChar {
    signature: Signature,
}

impl ScalarUDFImpl for ToChar {
    fn name(&self) -> &str {
        "to_char"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let [value, format] = types else {
            return plan_err!("function to_char takes two arguments");
        };
        if !matches!(
            format,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
        ) {
            return plan_err!("function to_char({value}, {format}) does not exist");
        }
        // A number is numformat.rs's.
        if let Some(number) = crate::numformat::number_type(value) {
            return Ok(vec![number, DataType::Utf8]);
        }
        let value = match value {
            // Postgres has no to_char of a date: the date is a timestamptz, the preferred type of
            // the two it casts to, its midnight in the session's zone (SessionTimeZone), whose
            // abbreviation TZ writes.
            DataType::Date32 | DataType::Date64 => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            // Text: numeric's, or not, which DataFusion cannot tell apart while it plans (a
            // cast's field loses the mark there): numeric.rs's rule, which sees the casts, puts
            // numformat's function in place of the one and refuses the other (refusal).
            DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                DataType::Utf8
            }
            DataType::Timestamp(_, zone) => {
                DataType::Timestamp(TimeUnit::Microsecond, zone.clone())
            }
            // Nor of a time: the time is an interval.
            DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Microsecond),
            DataType::Interval(_) | DataType::Duration(_) => {
                DataType::Interval(IntervalUnit::MonthDayNano)
            }
            other => return plan_err!("function to_char({other}, text) does not exist"),
        };
        Ok(vec![value, DataType::Utf8])
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if crate::numformat::number_type(&args.args[0].data_type()).is_some() {
            return crate::numformat::to_char(&args);
        }
        if matches!(args.args[0].data_type(), DataType::Utf8) {
            return internal_err!("to_char of text is numeric.rs's rule's to rewrite or refuse");
        }
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let values = args.args[0].to_array(rows)?;
        let formats = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let formats = formats.as_string::<i32>();
        let zone = match values.data_type() {
            DataType::Timestamp(_, Some(zone)) => Some(Zone::of(zone)),
            _ => None,
        };
        // The format is a literal almost always: parsed once.
        let mut parsed: Option<(String, Vec<Node>)> = None;
        let texts = (0..rows)
            .map(|i| {
                if values.is_null(i) || formats.is_null(i) || formats.value(i).is_empty() {
                    return Ok(None);
                }
                let format = formats.value(i);
                if parsed.as_ref().is_none_or(|(f, _)| f != format) {
                    parsed = Some((format.to_owned(), parse(format)));
                }
                let nodes = &parsed.as_ref().expect("parsed above").1;
                let Some((fields, interval)) = fields(&values, i, zone.as_ref())? else {
                    return Ok(None);
                };
                render(nodes, &fields, interval).map(Some)
            })
            .collect::<Result<StringArray, Refusal>>()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let output: ArrayRef = Arc::new(texts);
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// The zone a timestamptz's local time and abbreviation are of: the session's, which
/// SessionTimeZone puts the value in. A zone that is no IANA name (a literal's `+08:00`) is left
/// there only in a UTC session, since the session's TimeZone is always one (timezone::canonical).
struct Zone(chrono_tz::Tz);

impl Zone {
    fn of(name: &str) -> Zone {
        Zone(name.parse().unwrap_or(chrono_tz::UTC))
    }

    /// The offset, seconds east, and abbreviation at `ts`.
    fn at(&self, ts: i64) -> Result<(i32, String), Refusal> {
        let utc = DateTime::from_timestamp_micros(ts)
            .ok_or_else(|| Refusal::new("22008", "timestamp out of range"))?;
        let offset = self.0.offset_from_utc_datetime(&utc.naive_utc());
        let east = offset.fix().local_minus_utc();
        let name = (offset.abbreviation()).map_or_else(|| offset_text(east), str::to_owned);
        Ok((east, name))
    }
}

/// The abbreviation tzdata gives a zone's offset where it has no name, which chrono_tz leaves out:
/// `+08`, `+1030`, `-0330`.
pub(crate) fn offset_text(east: i32) -> String {
    let sign = if east < 0 { '-' } else { '+' };
    let (hours, rest) = (east.abs() / 3600, east.abs() % 3600);
    match (rest / 60, rest % 60) {
        (0, 0) => format!("{sign}{hours:02}"),
        (minutes, 0) => format!("{sign}{hours:02}{minutes:02}"),
        (minutes, seconds) => format!("{sign}{hours:02}{minutes:02}{seconds:02}"),
    }
}

/// Postgres's fmt_tm and fsec: a timestamp's calendar fields, or an interval's (interval2itm).
#[derive(Default)]
struct Fields {
    year: i64,
    mon: i64,
    mday: i64,
    hour: i64,
    min: i64,
    sec: i64,
    fsec: i64,
    wday: i64,
    yday: i64,
    gmtoff: i32,
    tzn: Option<String>,
}

/// Row `i`'s fields, and whether they are an interval's; None for ±infinity, which to_char
/// writes as NULL.
fn fields(
    values: &ArrayRef,
    i: usize,
    zone: Option<&Zone>,
) -> Result<Option<(Fields, bool)>, Refusal> {
    Ok(Some(match values.data_type() {
        DataType::Timestamp(..) => {
            let ts = values.as_primitive::<TimestampMicrosecondType>().value(i);
            if ts == i64::MAX || ts == i64::MIN {
                return Ok(None);
            }
            let (gmtoff, tzn) = match zone {
                Some(zone) => {
                    let (east, name) = zone.at(ts)?;
                    (east, Some(name))
                }
                None => (0, None),
            };
            let local = ts + i64::from(gmtoff) * 1_000_000;
            (timestamp_fields(local, gmtoff, tzn), false)
        }
        DataType::Date32 => {
            let date = values.as_primitive::<Date32Type>().value(i);
            if date == i32::MAX || date == i32::MIN {
                return Ok(None);
            }
            (
                timestamp_fields(crate::datetime::date_timestamp(date)?, 0, None),
                false,
            )
        }
        DataType::Time64(_) => {
            let time = values.as_primitive::<Time64MicrosecondType>().value(i);
            (interval_fields(0, 0, time), true)
        }
        _ => {
            let v = values.as_primitive::<IntervalMonthDayNanoType>().value(i);
            if !finite_interval(v) {
                return Ok(None);
            }
            (interval_fields(v.months, v.days, interval_time(v)), true)
        }
    }))
}

/// timestamp2tm's fields of a local time, with the weekday and day of the year to_char adds.
fn timestamp_fields(local: i64, gmtoff: i32, tzn: Option<String>) -> Fields {
    let t = tm(local);
    let thisdate = date2j(t.year, t.mon, t.mday);
    Fields {
        year: i64::from(t.year),
        mon: i64::from(t.mon),
        mday: i64::from(t.mday),
        hour: t.hour,
        min: t.min,
        sec: t.sec,
        fsec: t.fsec,
        wday: j2day(thisdate),
        yday: thisdate - date2j(t.year, 1, 1) + 1,
        gmtoff,
        tzn,
    }
}

/// interval2itm's fields (C's division, toward zero); the day of the year approximates the span.
fn interval_fields(months: i32, days: i32, time: i64) -> Fields {
    let (year, mon) = (i64::from(months / 12), i64::from(months % 12));
    let mday = i64::from(days);
    Fields {
        year,
        mon,
        mday,
        hour: time / 3_600_000_000,
        min: time / 60_000_000 % 60,
        sec: time / 1_000_000 % 60,
        fsec: time % 1_000_000,
        yday: (year * 12 + mon) * 30 + mday,
        ..Fields::default()
    }
}

// ---------------------------------------------------------------------------------------------
// the format

/// formatting.c's keywords by their spellings, whose case is their meaning: `DAY`, `Day` and
/// `day` write the name in three cases.
#[allow(clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Key {
    ADotD,
    AMDot,
    AD,
    AM,
    BDotC,
    BC,
    CC,
    DAY,
    DDD,
    DD,
    DY,
    Day,
    Dy,
    D,
    FF1,
    FF2,
    FF3,
    FF4,
    FF5,
    FF6,
    FX,
    HH24,
    HH12,
    HH,
    IDDD,
    ID,
    IW,
    IYYY,
    IYY,
    IY,
    I,
    J,
    MI,
    MM,
    MONTH,
    MON,
    MS,
    Month,
    Mon,
    OF,
    PMDot,
    PM,
    Q,
    RM,
    SSSS,
    SS,
    TZH,
    TZM,
    TZ,
    US,
    WW,
    W,
    YCommaYYY,
    YYYY,
    YYY,
    YY,
    Y,
    LowerADotD,
    LowerAMDot,
    LowerAD,
    LowerAM,
    LowerBDotC,
    LowerBC,
    LowerDay,
    LowerDy,
    LowerMonth,
    LowerMon,
    LowerPMDot,
    LowerPM,
    LowerRM,
    LowerTZ,
}

/// DCH_keywords, in its order: a keyword's longer spellings before the shorter ones it starts
/// with (`DDD` before `DD`), the first that the text starts with is the one.
const KEYWORDS: &[(&str, Key)] = {
    use Key::*;
    &[
        ("A.D.", ADotD),
        ("A.M.", AMDot),
        ("AD", AD),
        ("AM", AM),
        ("B.C.", BDotC),
        ("BC", BC),
        ("CC", CC),
        ("DAY", DAY),
        ("DDD", DDD),
        ("DD", DD),
        ("DY", DY),
        ("Day", Day),
        ("Dy", Dy),
        ("D", D),
        ("FF1", FF1),
        ("FF2", FF2),
        ("FF3", FF3),
        ("FF4", FF4),
        ("FF5", FF5),
        ("FF6", FF6),
        ("FX", FX),
        ("HH24", HH24),
        ("HH12", HH12),
        ("HH", HH),
        ("IDDD", IDDD),
        ("ID", ID),
        ("IW", IW),
        ("IYYY", IYYY),
        ("IYY", IYY),
        ("IY", IY),
        ("I", I),
        ("J", J),
        ("MI", MI),
        ("MM", MM),
        ("MONTH", MONTH),
        ("MON", MON),
        ("MS", MS),
        ("Month", Month),
        ("Mon", Mon),
        ("OF", OF),
        ("P.M.", PMDot),
        ("PM", PM),
        ("Q", Q),
        ("RM", RM),
        ("SSSSS", SSSS),
        ("SSSS", SSSS),
        ("SS", SS),
        ("TZH", TZH),
        ("TZM", TZM),
        ("TZ", TZ),
        ("US", US),
        ("WW", WW),
        ("W", W),
        ("Y,YYY", YCommaYYY),
        ("YYYY", YYYY),
        ("YYY", YYY),
        ("YY", YY),
        ("Y", Y),
        ("a.d.", LowerADotD),
        ("a.m.", LowerAMDot),
        ("ad", LowerAD),
        ("am", LowerAM),
        ("b.c.", LowerBDotC),
        ("bc", LowerBC),
        ("cc", CC),
        ("day", LowerDay),
        ("ddd", DDD),
        ("dd", DD),
        ("dy", LowerDy),
        ("d", D),
        ("ff1", FF1),
        ("ff2", FF2),
        ("ff3", FF3),
        ("ff4", FF4),
        ("ff5", FF5),
        ("ff6", FF6),
        ("fx", FX),
        ("hh24", HH24),
        ("hh12", HH12),
        ("hh", HH),
        ("iddd", IDDD),
        ("id", ID),
        ("iw", IW),
        ("iyyy", IYYY),
        ("iyy", IYY),
        ("iy", IY),
        ("i", I),
        ("j", J),
        ("mi", MI),
        ("mm", MM),
        ("month", LowerMonth),
        ("mon", LowerMon),
        ("ms", MS),
        ("of", OF),
        ("p.m.", LowerPMDot),
        ("pm", LowerPM),
        ("q", Q),
        ("rm", LowerRM),
        ("sssss", SSSS),
        ("ssss", SSSS),
        ("ss", SS),
        ("tzh", TZH),
        ("tzm", TZM),
        ("tz", LowerTZ),
        ("us", US),
        ("ww", WW),
        ("w", W),
        ("y,yyy", YCommaYYY),
        ("yyyy", YYYY),
        ("yyy", YYY),
        ("yy", YY),
        ("y", Y),
    ]
};

pub(crate) const FM: u8 = 0x01;
pub(crate) const TH_UPPER: u8 = 0x02;
pub(crate) const TH_LOWER: u8 = 0x04;
const SP: u8 = 0x08;
const TM: u8 = 0x10;

const PREFIXES: &[(&str, u8)] = &[("FM", FM), ("fm", FM), ("TM", TM), ("tm", TM)];
const POSTFIXES: &[(&str, u8)] = &[("TH", TH_UPPER), ("th", TH_LOWER), ("SP", SP)];

/// A FormatNode. to_char writes every node but a keyword as it is; to_timestamp reads a space or
/// a separator of the format as one of either or none, any other character as any one.
#[derive(Debug, PartialEq)]
pub(crate) enum Node {
    /// A keyword as spelled (`SSSSS`, `ddd`): to_timestamp reads a number as wide as the spelling
    /// and names it so in errors.
    Action {
        key: Key,
        suffix: u8,
        name: &'static str,
    },
    /// A character outside quotes that is neither, or any character inside them.
    Char(String),
    /// ASCII punctuation outside quotes (is_separator_char).
    Separator(String),
    Space(String),
}

impl Node {
    /// The text of a node that is no keyword.
    pub(crate) fn text(&self) -> &str {
        match self {
            Node::Action { name, .. } => name,
            Node::Char(text) | Node::Separator(text) | Node::Space(text) => text,
        }
    }
}

/// parse_format of DCH_keywords and DCH_suff, not in standard mode.
pub(crate) fn parse(format: &str) -> Vec<Node> {
    parse_format(format, false).expect("only standard mode refuses a format")
}

/// parse_format in standard mode (jsonpath's .datetime()): outside quotes, only the separators
/// `-./,':;` and spaces, each of which the input must then have.
pub(crate) fn parse_std(format: &str) -> Result<Vec<Node>, Refusal> {
    parse_format(format, true)
}

fn parse_format(format: &str, std: bool) -> Result<Vec<Node>, Refusal> {
    let mut nodes = Vec::new();
    let mut s = format;
    while !s.is_empty() {
        let mut suffix = 0;
        if let Some((name, id)) = PREFIXES.iter().find(|(name, _)| s.starts_with(name)) {
            suffix |= id;
            s = &s[name.len()..];
        }
        let key = s.chars().next().and_then(|first| {
            KEYWORDS
                .iter()
                .filter(|(name, _)| name.starts_with(first))
                .find(|(name, _)| s.starts_with(name))
        });
        if let Some((name, key)) = key {
            s = &s[name.len()..];
            if let Some((name, id)) = POSTFIXES.iter().find(|(name, _)| s.starts_with(name)) {
                suffix |= id;
                s = &s[name.len()..];
            }
            nodes.push(Node::Action {
                key: *key,
                suffix,
                name,
            });
            continue;
        }
        if s.is_empty() {
            break;
        }
        if std && !s.starts_with('"') {
            let c = s.chars().next().expect("not empty");
            if !"-./,':; ".contains(c) {
                return Err(Refusal::new(
                    "22007",
                    format!("invalid datetime format separator: \"{c}\""),
                ));
            }
            // A space too: standard mode reads both alike, as the character itself.
            nodes.push(Node::Separator(c.to_string()));
            s = &s[1..];
            continue;
        }
        if let Some(quoted) = s.strip_prefix('"') {
            // A double-quoted literal; a backslash quotes the next character.
            let mut chars = quoted.char_indices();
            let mut end = quoted.len();
            while let Some((at, c)) = chars.next() {
                match c {
                    '"' => {
                        end = at + 1;
                        break;
                    }
                    '\\' if at + 1 < quoted.len() => {
                        if let Some((_, next)) = chars.next() {
                            nodes.push(Node::Char(next.to_string()));
                        }
                    }
                    c => nodes.push(Node::Char(c.to_string())),
                }
            }
            s = &quoted[end.min(quoted.len())..];
            continue;
        }
        // Outside quotes, a backslash is special only before a double quote.
        if let Some(rest) = s.strip_prefix('\\')
            && rest.starts_with('"')
        {
            s = rest;
        }
        let c = s.chars().next().expect("not empty");
        let text = c.to_string();
        nodes.push(match c {
            c if c.is_ascii_punctuation() => Node::Separator(text),
            // isspace: ASCII's, the vertical tab too.
            ' ' | '\t' | '\n' | '\x0b' | '\x0c' | '\r' => Node::Space(text),
            _ => Node::Char(text),
        });
        s = &s[c.len_utf8()..];
    }
    Ok(nodes)
}

// ---------------------------------------------------------------------------------------------
// DCH_to_char

const MONTHS_FULL: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const DAYS_SHORT: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const RM_UPPER: [&str; 12] = [
    "XII", "XI", "X", "IX", "VIII", "VII", "VI", "V", "IV", "III", "II", "I",
];
const RM_LOWER: [&str; 12] = [
    "xii", "xi", "x", "ix", "viii", "vii", "vi", "v", "iv", "iii", "ii", "i",
];

/// INVALID_FOR_INTERVAL.
fn for_interval() -> Refusal {
    Refusal::new(
        "22007",
        "invalid format specification for an interval value",
    )
    .hint("Intervals are not tied to specific calendar dates.")
}

/// ADJUST_YEAR: no year 0 of a timestamp, 1 BC is 1; an interval's years as they are.
fn adjust_year(year: i64, interval: bool) -> i64 {
    match interval || year > 0 {
        true => year,
        false => -(year - 1),
    }
}

/// get_th: the ordinal suffix of a number's text, the teens' `th`.
fn th(number: &str, upper: bool) -> Result<&'static str, Refusal> {
    let bytes = number.as_bytes();
    let Some(&last) = bytes.last().filter(|b| b.is_ascii_digit()) else {
        return Err(Refusal::new(
            "22P02",
            format!("\"{number}\" is not a number"),
        ));
    };
    let teen = bytes.len() > 1 && bytes[bytes.len() - 2] == b'1';
    let index = match (teen, last) {
        (false, b'1') => 0,
        (false, b'2') => 1,
        (false, b'3') => 2,
        _ => 3,
    };
    Ok(match upper {
        true => ["ST", "ND", "RD", "TH"][index],
        false => ["st", "nd", "rd", "th"][index],
    })
}

/// sprintf's `%0*d`: at least `width` digits, the sign counted, zeros after it.
fn padded(v: i64, width: usize) -> String {
    format!("{v:0width$}")
}

/// A number's text, at least two digits (three with a sign) unless FM.
fn two(v: i64, suffix: u8) -> String {
    let width = match (suffix & FM != 0, v >= 0) {
        (true, _) => 0,
        (false, true) => 2,
        (false, false) => 3,
    };
    padded(v, width)
}

/// sprintf's `%*s` of -9 (left-justified in nine) unless FM.
fn name(text: &str, suffix: u8) -> String {
    match suffix & FM != 0 {
        true => text.to_owned(),
        false => format!("{text:<9}"),
    }
}

fn upper_case(text: &str) -> String {
    text.to_ascii_uppercase()
}

fn lower_case(text: &str) -> String {
    text.to_ascii_lowercase()
}

/// date2isoyearday: the day of the ISO year.
fn isoyearday(year: i32, mon: i32, mday: i32) -> i64 {
    let isoyear = date2isoyear(year, mon, mday) as i32;
    date2j(year, mon, mday) - crate::datefns::isoweek2j(isoyear, 1) + 1
}

fn render(nodes: &[Node], f: &Fields, interval: bool) -> Result<String, Refusal> {
    use Key::*;
    let mut out = String::new();
    let refuse_interval = || match interval {
        true => Err(for_interval()),
        false => Ok(()),
    };
    // The calendar's date functions take i32 years, months and days.
    let (y, m, d) = (f.year as i32, f.mon as i32, f.mday as i32);
    let pm = f.hour % 24 >= 12;
    for node in nodes {
        let (key, suffix) = match node {
            Node::Action { key, suffix, .. } => (*key, *suffix),
            text => {
                out.push_str(text.text());
                continue;
            }
        };
        // A number's text, and whether TH and th append to it.
        let number: Option<String> = match key {
            AMDot | PMDot => {
                out.push_str(if pm { "P.M." } else { "A.M." });
                None
            }
            AM | PM => {
                out.push_str(if pm { "PM" } else { "AM" });
                None
            }
            LowerAMDot | LowerPMDot => {
                out.push_str(if pm { "p.m." } else { "a.m." });
                None
            }
            LowerAM | LowerPM => {
                out.push_str(if pm { "pm" } else { "am" });
                None
            }
            HH | HH12 => {
                let hour = match f.hour % 12 {
                    0 => 12,
                    h => h,
                };
                let width = match (suffix & FM != 0, f.hour >= 0) {
                    (true, _) => 0,
                    (false, true) => 2,
                    (false, false) => 3,
                };
                Some(padded(hour, width))
            }
            HH24 => Some(two(f.hour, suffix)),
            MI => Some(two(f.min, suffix)),
            SS => Some(two(f.sec, suffix)),
            FF1 => Some(padded(f.fsec / 100_000, 1)),
            FF2 => Some(padded(f.fsec / 10_000, 2)),
            FF3 | MS => Some(padded(f.fsec / 1_000, 3)),
            FF4 => Some(padded(f.fsec / 100, 4)),
            FF5 => Some(padded(f.fsec / 10, 5)),
            FF6 | US => Some(padded(f.fsec, 6)),
            SSSS => Some((f.hour * 3600 + f.min * 60 + f.sec).to_string()),
            LowerTZ | TZ => {
                refuse_interval()?;
                if let Some(tzn) = &f.tzn {
                    out.push_str(&match key {
                        LowerTZ => lower_case(tzn),
                        _ => tzn.clone(),
                    });
                }
                None
            }
            TZH => {
                refuse_interval()?;
                let sign = if f.gmtoff >= 0 { '+' } else { '-' };
                out.push_str(&format!("{sign}{:02}", f.gmtoff.abs() / 3600));
                None
            }
            TZM => {
                refuse_interval()?;
                out.push_str(&format!("{:02}", f.gmtoff.abs() % 3600 / 60));
                None
            }
            OF => {
                refuse_interval()?;
                let sign = if f.gmtoff >= 0 { '+' } else { '-' };
                let width = if suffix & FM != 0 { 0 } else { 2 };
                out.push_str(&format!("{sign}{:0width$}", f.gmtoff.abs() / 3600));
                if f.gmtoff.abs() % 3600 != 0 {
                    out.push_str(&format!(":{:02}", f.gmtoff.abs() % 3600 / 60));
                }
                None
            }
            ADotD | BDotC => {
                refuse_interval()?;
                out.push_str(if f.year <= 0 { "B.C." } else { "A.D." });
                None
            }
            AD | BC => {
                refuse_interval()?;
                out.push_str(if f.year <= 0 { "BC" } else { "AD" });
                None
            }
            LowerADotD | LowerBDotC => {
                refuse_interval()?;
                out.push_str(if f.year <= 0 { "b.c." } else { "a.d." });
                None
            }
            LowerAD | LowerBC => {
                refuse_interval()?;
                out.push_str(if f.year <= 0 { "bc" } else { "ad" });
                None
            }
            MONTH | Month | LowerMonth | MON | Mon | LowerMon => {
                refuse_interval()?;
                if f.mon == 0 {
                    continue;
                }
                let full = matches!(key, MONTH | Month | LowerMonth);
                let text = match full {
                    true => MONTHS_FULL[(f.mon - 1) as usize],
                    false => MONTHS[(f.mon - 1) as usize],
                };
                let text = match key {
                    MONTH | MON => upper_case(text),
                    LowerMonth | LowerMon => lower_case(text),
                    _ => text.to_owned(),
                };
                // TM's localized names are not padded; the C locale's are these.
                out.push_str(&match full && suffix & TM == 0 {
                    true => name(&text, suffix),
                    false => text,
                });
                None
            }
            MM => Some(two(f.mon, suffix)),
            DAY | Day | LowerDay | DY | Dy | LowerDy => {
                refuse_interval()?;
                let full = matches!(key, DAY | Day | LowerDay);
                let text = match full {
                    true => DAYS[f.wday as usize],
                    false => DAYS_SHORT[f.wday as usize],
                };
                let text = match key {
                    DAY | DY => upper_case(text),
                    LowerDay | LowerDy => lower_case(text),
                    _ => text.to_owned(),
                };
                out.push_str(&match full && suffix & TM == 0 {
                    true => name(&text, suffix),
                    false => text,
                });
                None
            }
            DDD | IDDD => {
                let day = match key {
                    DDD => f.yday,
                    _ => isoyearday(y, m, d),
                };
                Some(padded(day, if suffix & FM != 0 { 0 } else { 3 }))
            }
            DD => Some(padded(f.mday, if suffix & FM != 0 { 0 } else { 2 })),
            D => {
                refuse_interval()?;
                Some((f.wday + 1).to_string())
            }
            ID => {
                refuse_interval()?;
                Some(if f.wday == 0 { 7 } else { f.wday }.to_string())
            }
            WW => Some(padded(
                (f.yday - 1) / 7 + 1,
                if suffix & FM != 0 { 0 } else { 2 },
            )),
            IW => Some(padded(
                date2isoweek(y, m, d),
                if suffix & FM != 0 { 0 } else { 2 },
            )),
            Q => {
                if f.mon == 0 {
                    continue;
                }
                Some(((f.mon - 1) / 3 + 1).to_string())
            }
            CC => {
                let century = match (interval, f.year > 0) {
                    (true, _) => f.year / 100,
                    // Century 20 is 1901 to 2000.
                    (false, true) => (f.year - 1) / 100 + 1,
                    // Century 6 BC is 600 BC to 501 BC.
                    (false, false) => f.year / 100 - 1,
                };
                Some(match (-99..=99).contains(&century) {
                    true => two(century, suffix),
                    false => century.to_string(),
                })
            }
            YCommaYYY => {
                let year = adjust_year(f.year, interval);
                let thousands = year / 1000;
                Some(format!(
                    "{thousands},{}",
                    padded(year - thousands * 1000, 3)
                ))
            }
            YYYY | IYYY | YYY | IYY | YY | IY | Y | I => {
                let year = match key {
                    YYYY | YYY | YY | Y => adjust_year(f.year, interval),
                    _ => adjust_year(date2isoyear(y, m, d), interval),
                };
                let (digits, modulo) = match key {
                    YYYY | IYYY => (4, None),
                    YYY | IYY => (3, Some(1000)),
                    YY | IY => (2, Some(100)),
                    _ => (1, Some(10)),
                };
                // The width is the calendar year's, also of an ISO year: an interval's year 0 is ISO
                // year -1, `-001`.
                let calendar = adjust_year(f.year, interval) >= 0;
                let width = match (suffix & FM != 0, calendar, digits) {
                    (_, _, 1) => 1,
                    (true, _, _) => 0,
                    (false, true, w) => w,
                    (false, false, w) => w + 1,
                };
                Some(padded(modulo.map_or(year, |m| year % m), width))
            }
            RM | LowerRM => {
                // An interval's '12 months' is a year and no month: written too.
                if f.mon == 0 && f.year == 0 {
                    continue;
                }
                let index = if f.mon == 0 {
                    if f.year >= 0 { 0 } else { 11 }
                } else if f.mon < 0 {
                    (-(f.mon + 1)) as usize
                } else {
                    (12 - f.mon) as usize
                };
                let months = if key == RM { &RM_UPPER } else { &RM_LOWER };
                out.push_str(&match suffix & FM != 0 {
                    true => months[index].to_owned(),
                    false => format!("{:<4}", months[index]),
                });
                None
            }
            W => Some(((f.mday - 1) / 7 + 1).to_string()),
            J => Some(date2j(y, m, d).to_string()),
            FX => None,
        };
        if let Some(mut text) = number {
            if suffix & (TH_UPPER | TH_LOWER) != 0 {
                let ordinal = th(&text, suffix & TH_UPPER != 0)?;
                text.push_str(ordinal);
            }
            out.push_str(&text);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(local: &str) -> Fields {
        let ts = crate::datetime::timestamp_in(local, &Default::default()).expect("a timestamp");
        timestamp_fields(ts, 0, None)
    }

    fn to_char(f: &Fields, format: &str, interval: bool) -> String {
        render(&parse(format), f, interval).expect("formats")
    }

    // Postgres 17's answers.
    #[test]
    fn writes_as_postgres() {
        let t = at("2021-03-04 05:06:07.891234");
        assert_eq!(
            to_char(&t, "YYYY-MM-DD HH24:MI:SS.US", false),
            "2021-03-04 05:06:07.891234"
        );
        assert_eq!(
            to_char(&t, "Day DD Month YYYY", false),
            "Thursday  04 March     2021"
        );
        assert_eq!(
            to_char(&t, "FMDay FMDDth FMMonth", false),
            "Thursday 4th March"
        );
        assert_eq!(
            to_char(&t, "HH12 AM a.m. Dy dy DY", false),
            "05 AM a.m. Thu thu THU"
        );
        assert_eq!(
            to_char(&t, "\"Q\"Q WW IW IYYY J DDD ID D", false),
            "Q1 09 09 2021 2459278 063 4 5"
        );
        assert_eq!(
            to_char(&t, "CCth RM rm FMRM.", false),
            "21st III  iii  III."
        );
        assert_eq!(
            to_char(&t, "Y,YYY YYY YY Y SSSS MS FF1", false),
            "2,021 021 21 1 18367 891 8"
        );
        let bc = at("0044-03-15 12:00 BC");
        assert_eq!(to_char(&bc, "YYYY BC B.C. CC", false), "0044 BC B.C. -01");
        let i = interval_fields(14, 3, -(27 * 3600 + 3) * 1_000_000);
        assert_eq!(
            to_char(&i, "YYYY MM DD HH24 MI SS", true),
            "0001 02 03 -27 00 -03"
        );
        assert_eq!(to_char(&i, "HH12 DDD", true), "-03 423");
        assert!(render(&parse("Day"), &i, true).is_err());
    }

    #[test]
    fn parses_as_postgres() {
        assert_eq!(
            parse("FMDDth \"YYYY\\\"\"x\\\"-SSSSS"),
            vec![
                Node::Action {
                    key: Key::DD,
                    suffix: FM | TH_LOWER,
                    name: "DD",
                },
                Node::Space(" ".into()),
                Node::Char("Y".into()),
                Node::Char("Y".into()),
                Node::Char("Y".into()),
                Node::Char("Y".into()),
                Node::Char("\"".into()),
                Node::Char("x".into()),
                Node::Separator("\"".into()),
                Node::Separator("-".into()),
                Node::Action {
                    key: Key::SSSS,
                    suffix: 0,
                    name: "SSSSS",
                },
            ]
        );
    }
}
