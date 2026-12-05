//! strata: a zone's POSIX TZ string (RFC 8536 §3.3, the footer zic writes after a TZif file's
//! transitions; prebuilt/footers.rs). Postgres's localtime.c follows it past a zone's last
//! transition, so the zone keeps its daylight saving time after 2099, where the precomputed
//! transitions of timezones.rs end.

use chrono::LocalResult;

use crate::timezone_impl::FixedTimespan;

const SECS_PER_DAY: i64 = 86_400;

/// Standard time, and daylight saving time with the dates it starts and ends.
pub(crate) struct Rule {
    std: FixedTimespan,
    dst: Option<(FixedTimespan, When, When)>,
}

/// A change: its day of the year and its time, in the local time it ends.
#[derive(Clone, Copy)]
struct When {
    day: Day,
    time: i64,
}

#[derive(Clone, Copy)]
enum Day {
    /// `Jn`: 1 to 365, February 29 never counted.
    Julian(i64),
    /// `n`: 0 to 365, February 29 counted.
    Zero(i64),
    /// `Mm.w.d`: the w-th (5: last) weekday d (0: Sunday) of month m.
    Month(i64, i64, i64),
}

impl Rule {
    /// The rule `footer` spells, if it has daylight saving time: one without is the zone's last
    /// transition's offset forever, as the precomputed transitions already say.
    pub(crate) fn with_dst(footer: &'static str) -> Option<Rule> {
        let rule = Parser(footer).rule()?;
        rule.dst.is_some().then_some(rule)
    }

    /// The span in effect at `utc` seconds: after the latest change at or before it, in the years
    /// around it (a southern zone's daylight saving time spans the new year).
    pub(crate) fn at(&self, utc: i64) -> FixedTimespan {
        let Some((dst, start, end)) = &self.dst else {
            return self.std;
        };
        let year = civil_year((utc + total(&self.std)).div_euclid(SECS_PER_DAY));
        let mut latest: Option<(i64, bool)> = None;
        for year in year - 1..=year + 1 {
            for (change, to_dst) in [
                (start.utc(year, total(&self.std)), true),
                (end.utc(year, total(dst)), false),
            ] {
                if change <= utc && latest.is_none_or(|(at, _)| change > at) {
                    latest = Some((change, to_dst));
                }
            }
        }
        match latest {
            Some((_, true)) => *dst,
            _ => self.std,
        }
    }

    /// The spans a local time of `local` seconds can be in: none in a gap, two in an overlap,
    /// the earlier instant first.
    pub(crate) fn local(&self, local: i64) -> LocalResult<FixedTimespan> {
        let Some((dst, ..)) = &self.dst else {
            return LocalResult::Single(self.std);
        };
        let fits = |span: &FixedTimespan| self.at(local - total(span)) == *span;
        match (fits(dst), fits(&self.std)) {
            (true, true) if total(dst) >= total(&self.std) => {
                LocalResult::Ambiguous(*dst, self.std)
            }
            (true, true) => LocalResult::Ambiguous(self.std, *dst),
            (true, false) => LocalResult::Single(*dst),
            (false, true) => LocalResult::Single(self.std),
            (false, false) => LocalResult::None,
        }
    }
}

fn total(span: &FixedTimespan) -> i64 {
    i64::from(span.utc_offset + span.dst_offset)
}

impl When {
    /// The instant of this change in `year`, its local time offset by `offset` seconds east.
    fn utc(&self, year: i64, offset: i64) -> i64 {
        let january = days_from_civil(year, 1, 1);
        let day = match self.day {
            Day::Julian(n) => january + n - 1 + i64::from(leap(year) && n >= 60),
            Day::Zero(n) => january + n,
            Day::Month(month, week, weekday) => {
                let first = days_from_civil(year, month, 1);
                // 1970-01-01 was a Thursday.
                let first_weekday = (first + 4).rem_euclid(7);
                let mut mday = 1 + (weekday - first_weekday).rem_euclid(7) + (week - 1) * 7;
                while mday > days_in_month(year, month) {
                    mday -= 7;
                }
                first + mday - 1
            }
        };
        day * SECS_PER_DAY + self.time - offset
    }
}

fn leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Hinnant's days_from_civil).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The year of a day since 1970-01-01 (Hinnant's civil_from_days).
fn civil_year(days: i64) -> i64 {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    yoe + era * 400 + i64::from(month <= 2)
}

/// A reader of a POSIX TZ string: `std offset [dst [offset] [,start[/time],end[/time]]]`.
struct Parser(&'static str);

impl Parser {
    fn rule(&mut self) -> Option<Rule> {
        let std_name = self.name()?;
        // POSIX offsets count hours west.
        let std_offset = -self.time()?;
        let std = span(std_offset, 0, std_name);
        if self.0.is_empty() {
            return Some(Rule { std, dst: None });
        }
        let dst_name = self.name()?;
        let dst_offset = match self.0.starts_with([',']) || self.0.is_empty() {
            true => std_offset + 3600,
            false => -self.time()?,
        };
        let dst = span(std_offset, dst_offset - std_offset, dst_name);
        // A rule without dates is not what zic writes; the precomputed transitions stand.
        self.0 = self.0.strip_prefix(',')?;
        let start = self.when()?;
        self.0 = self.0.strip_prefix(',')?;
        let end = self.when()?;
        self.0.is_empty().then_some(Rule {
            std,
            dst: Some((dst, start, end)),
        })
    }

    /// A name: `<+0330>`, its text without the brackets, or letters.
    fn name(&mut self) -> Option<&'static str> {
        let s = self.0;
        let (name, rest) = match s.strip_prefix('<') {
            Some(quoted) => {
                let end = quoted.find('>')?;
                (&quoted[..end], &quoted[end + 1..])
            }
            None => {
                let end = s.find(|c: char| !c.is_ascii_alphabetic()).unwrap_or(s.len());
                (&s[..end], &s[end..])
            }
        };
        self.0 = rest;
        (!name.is_empty()).then_some(name)
    }

    /// `[+-]hh[:mm[:ss]]`, in seconds; hours past 24 for RFC 8536's transition times.
    fn time(&mut self) -> Option<i64> {
        let sign = match self.0.as_bytes().first()? {
            b'-' => -1,
            _ => 1,
        };
        self.0 = self.0.trim_start_matches(['+', '-']);
        let mut seconds = 0;
        for (i, unit) in [3600, 60, 1].into_iter().enumerate() {
            if i > 0 {
                match self.0.strip_prefix(':') {
                    Some(rest) => self.0 = rest,
                    None => break,
                }
            }
            seconds += self.number()? * unit;
        }
        Some(sign * seconds)
    }

    fn number(&mut self) -> Option<i64> {
        let end = (self.0.find(|c: char| !c.is_ascii_digit())).unwrap_or(self.0.len());
        let number = self.0[..end].parse().ok()?;
        self.0 = &self.0[end..];
        Some(number)
    }

    /// A change: its date, then `/time`, 02:00 if none.
    fn when(&mut self) -> Option<When> {
        let day = if let Some(rest) = self.0.strip_prefix('J') {
            self.0 = rest;
            Day::Julian(self.number()?)
        } else if let Some(rest) = self.0.strip_prefix('M') {
            self.0 = rest;
            let month = self.number()?;
            self.0 = self.0.strip_prefix('.')?;
            let week = self.number()?;
            self.0 = self.0.strip_prefix('.')?;
            Day::Month(month, week, self.number()?)
        } else {
            Day::Zero(self.number()?)
        };
        let time = match self.0.strip_prefix('/') {
            Some(rest) => {
                self.0 = rest;
                self.time()?
            }
            None => 7200,
        };
        Some(When { day, time })
    }
}

fn span(utc_offset: i64, dst_offset: i64, name: &'static str) -> FixedTimespan {
    FixedTimespan {
        utc_offset: utc_offset as i32,
        dst_offset: dst_offset as i32,
        name: Some(name),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // New York's 2100 changes, Sydney's daylight saving time across the new year, Dublin's
    // negative one, Chatham's 2:45, and the local times of a gap and an overlap.
    #[test]
    fn follows_the_rule_past_the_transitions() {
        let utc = |y, m, d, secs| days_from_civil(y, m, d) * SECS_PER_DAY + secs;
        let ny = Rule::with_dst("EST5EDT,M3.2.0,M11.1.0").unwrap();
        // 2100-03-14 is the second Sunday of March; 02:00 EST is 07:00 UTC.
        assert_eq!(ny.at(utc(2100, 3, 14, 7 * 3600 - 1)).name, Some("EST"));
        assert_eq!(ny.at(utc(2100, 3, 14, 7 * 3600)).name, Some("EDT"));
        // 2100-11-07, the first Sunday of November: 02:00 EDT is 06:00 UTC.
        assert_eq!(ny.at(utc(2100, 11, 7, 6 * 3600 - 1)).name, Some("EDT"));
        assert_eq!(ny.at(utc(2100, 11, 7, 6 * 3600)).name, Some("EST"));
        assert_eq!(ny.at(utc(2400, 7, 1, 0)).name, Some("EDT"));
        let local = |y, m, d, secs| ny.local(utc(y, m, d, secs));
        assert!(matches!(local(2100, 3, 14, 2 * 3600 + 1800), LocalResult::None));
        assert!(matches!(
            local(2100, 11, 7, 3600 + 1800),
            LocalResult::Ambiguous(a, b) if a.name == Some("EDT") && b.name == Some("EST")
        ));
        assert!(matches!(local(2100, 7, 1, 0), LocalResult::Single(s) if s.name == Some("EDT")));

        let sydney = Rule::with_dst("AEST-10AEDT,M10.1.0,M4.1.0/3").unwrap();
        assert_eq!(sydney.at(utc(2101, 1, 1, 0)).name, Some("AEDT"));
        assert_eq!(sydney.at(utc(2101, 7, 1, 0)).name, Some("AEST"));
        assert_eq!(sydney.at(utc(2101, 7, 1, 0)).utc_offset, 36_000);

        let dublin = Rule::with_dst("IST-1GMT0,M10.5.0,M3.5.0/1").unwrap();
        let winter = dublin.at(utc(2101, 1, 1, 0));
        assert_eq!((winter.name, total(&winter)), (Some("GMT"), 0));
        let summer = dublin.at(utc(2101, 7, 1, 0));
        assert_eq!((summer.name, total(&summer)), (Some("IST"), 3600));

        let chatham = Rule::with_dst("<+1245>-12:45<+1345>,M9.5.0/2:45,M4.1.0/3:45").unwrap();
        let january = chatham.at(utc(2101, 1, 1, 0));
        assert_eq!((january.name, total(&january)), (Some("+1345"), 49_500));

        assert!(Rule::with_dst("<+01>-1").is_none());
        assert!(Rule::with_dst("UTC0").is_none());
        assert_eq!(civil_year(days_from_civil(2100, 12, 31)), 2100);
        assert_eq!(civil_year(days_from_civil(1969, 12, 31)), 1969);
    }
}
