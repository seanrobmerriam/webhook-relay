//! RFC 3339 formatting and parsing for millisecond timestamps.

use time::format_description::well_known::Rfc3339;
use time::macros::format_description;
use time::{OffsetDateTime, UtcOffset};

/// Formats Unix milliseconds as `2026-12-27T01:40:00.123Z`.
pub fn to_rfc3339(ms: i64) -> String {
    let dt = OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .expect("timestamp in range");
    dt.format(format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
    ))
    .expect("formattable")
}

/// Parses an RFC 3339 timestamp into Unix milliseconds.
pub fn parse_rfc3339(s: &str) -> Option<i64> {
    let dt = OffsetDateTime::parse(s, &Rfc3339)
        .ok()?
        .to_offset(UtcOffset::UTC);
    i64::try_from(dt.unix_timestamp_nanos() / 1_000_000).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_milliseconds() {
        let ms = 1_798_335_600_123;
        let s = to_rfc3339(ms);
        assert_eq!(s, "2026-12-27T01:40:00.123Z");
        assert_eq!(parse_rfc3339(&s), Some(ms));
    }

    #[test]
    fn parses_offsets_and_rejects_garbage() {
        assert_eq!(
            parse_rfc3339("2026-12-26T17:40:00-08:00"),
            parse_rfc3339("2026-12-27T01:40:00Z")
        );
        assert_eq!(parse_rfc3339("yesterday"), None);
    }
}
