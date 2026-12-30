//! ISO 8601 `TIMESTAMPTZ` literal parsing without a date/time dependency.
//!
//! Values are microseconds since the Unix epoch. Inputs without an explicit
//! offset use UTC, matching Phase E's deliberately fixed session-time-zone rule.

use crate::error::{EngineError, Result};

pub(crate) fn parse_timestamptz(input: &str) -> Result<i64> {
    parse(input).map_err(|reason| {
        EngineError::InvalidArgument(format!("invalid TIMESTAMPTZ literal {input:?}: {reason}"))
    })
}

fn parse(input: &str) -> std::result::Result<i64, &'static str> {
    let text = input.trim();
    if !text.is_ascii() {
        return Err("timestamp must contain only ASCII characters");
    }
    if text.len() < 10 {
        return Err("expected YYYY-MM-DD");
    }
    let year = decimal(&text[0..4], "year must contain four digits")?;
    if text.as_bytes().get(4) != Some(&b'-') || text.as_bytes().get(7) != Some(&b'-') {
        return Err("expected YYYY-MM-DD");
    }
    let month = decimal(&text[5..7], "month must contain two digits")?;
    let day = decimal(&text[8..10], "day must contain two digits")?;
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return Err("year or month is out of range");
    }
    let max_day = days_in_month(year, month);
    if day == 0 || day > max_day {
        return Err("day is out of range for the month");
    }

    let mut hour = 0i64;
    let mut minute = 0i64;
    let mut second = 0i64;
    let mut micros = 0i64;
    let mut offset_seconds = 0i64;
    let rest = &text[10..];
    if !rest.is_empty() {
        let time = rest
            .strip_prefix('T')
            .or_else(|| rest.strip_prefix('t'))
            .or_else(|| rest.strip_prefix(' '))
            .ok_or("expected T or a space before the time")?;
        let (clock, zone) = split_zone(time)?;
        let mut parts = clock.split(':');
        hour = decimal_width(parts.next().ok_or("missing hour")?, 2, "invalid hour")?;
        minute = decimal_width(parts.next().ok_or("missing minute")?, 2, "invalid minute")?;
        let seconds = parts.next();
        if parts.next().is_some() {
            return Err("too many clock fields");
        }
        if let Some(seconds) = seconds {
            let (whole, fraction) = seconds.split_once('.').unwrap_or((seconds, ""));
            second = decimal_width(whole, 2, "invalid second")?;
            if !fraction.is_empty() || seconds.contains('.') {
                if fraction.is_empty()
                    || fraction.len() > 6
                    || !fraction.bytes().all(|b| b.is_ascii_digit())
                {
                    return Err("fractional seconds need one to six digits");
                }
                micros = decimal(fraction, "invalid fractional seconds")?
                    * 10i64.pow(6 - fraction.len() as u32);
            }
        }
        if hour > 23 || minute > 59 || second > 59 {
            return Err("time is out of range");
        }
        offset_seconds = parse_zone(zone)?;
    }

    let days = days_from_civil(year, month, day);
    let local_seconds =
        days as i128 * 86_400 + hour as i128 * 3_600 + minute as i128 * 60 + second as i128;
    let utc_micros = (local_seconds - offset_seconds as i128) * 1_000_000 + micros as i128;
    i64::try_from(utc_micros).map_err(|_| "timestamp is outside the i64 microsecond range")
}

fn decimal_width(
    text: &str,
    width: usize,
    error: &'static str,
) -> std::result::Result<i64, &'static str> {
    if text.len() != width {
        return Err(error);
    }
    decimal(text, error)
}

fn decimal(text: &str, error: &'static str) -> std::result::Result<i64, &'static str> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(error);
    }
    text.parse().map_err(|_| error)
}

fn split_zone(time: &str) -> std::result::Result<(&str, &str), &'static str> {
    if let Some(clock) = time.strip_suffix('Z').or_else(|| time.strip_suffix('z')) {
        return Ok((clock, "Z"));
    }
    let zone_start = time
        .char_indices()
        .skip(1)
        .find_map(|(index, character)| matches!(character, '+' | '-').then_some(index));
    Ok(match zone_start {
        Some(index) => time.split_at(index),
        None => (time, ""),
    })
}

fn parse_zone(zone: &str) -> std::result::Result<i64, &'static str> {
    if zone.is_empty() || zone == "Z" {
        return Ok(0);
    }
    let sign = match zone.as_bytes()[0] {
        b'+' => 1,
        b'-' => -1,
        _ => return Err("invalid UTC offset"),
    };
    let offset = &zone[1..];
    let (hours, minutes) = if let Some((hours, minutes)) = offset.split_once(':') {
        (hours, minutes)
    } else if offset.len() == 4 {
        offset.split_at(2)
    } else if offset.len() == 2 {
        (offset, "00")
    } else {
        return Err("UTC offset must be HH, HHMM, or HH:MM");
    };
    let hours = decimal_width(hours, 2, "invalid UTC offset hour")?;
    let minutes = decimal_width(minutes, 2, "invalid UTC offset minute")?;
    if hours > 14 || minutes > 59 || (hours == 14 && minutes != 0) {
        return Err("UTC offset is out of range");
    }
    Ok(sign * (hours * 3_600 + minutes * 60))
}

const fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Days since 1970-01-01, using the proleptic Gregorian calendar.
const fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let adjusted_year = year - if month <= 2 { 1 } else { 0 };
    let era = if adjusted_year >= 0 {
        adjusted_year
    } else {
        adjusted_year - 399
    } / 400;
    let year_of_era = adjusted_year - era * 400;
    let shifted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * shifted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_date_time_fraction_and_offsets() {
        assert_eq!(parse_timestamptz("1970-01-01").unwrap(), 0);
        assert_eq!(parse_timestamptz("1970-01-01T00:00:00Z").unwrap(), 0);
        assert_eq!(
            parse_timestamptz("1970-01-01 01:02:03.123456+01:00").unwrap(),
            123_123_456
        );
        assert_eq!(
            parse_timestamptz("2026-12-16T01:02:03.123456Z").unwrap(),
            1_797_382_923_123_456
        );
        assert_eq!(
            parse_timestamptz("1969-12-31T23:59:59Z").unwrap(),
            -1_000_000
        );
    }

    #[test]
    fn rejects_invalid_dates_times_and_fractions() {
        for input in [
            "not a date",
            "2025-02-29",
            "2024-02-30",
            "2024-01-01T25:00:00Z",
            "2024-01-01T00:00:00.1234567Z",
            "2024-01-01T00:00:00+15:00",
            "2024-01-01T1:2:3Z",
            "2024-01-01T000:02:03Z",
            "2024-01-01T01:2:03Z",
            "2024-01-01T01:02:3Z",
            "2024-01-01T00:00:00+0:0",
            "2024-01-01junk",
            "２０２４-01-01",
            "2024-01-01T00:00:00±08:00",
        ] {
            assert!(parse_timestamptz(input).is_err(), "accepted {input:?}");
        }
    }
}
