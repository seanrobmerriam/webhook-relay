//! The retry schedule: what happens to a delivery after each attempt.

use crate::store::Next;

/// What one HTTP attempt produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The receiver answered.
    Response {
        status: u16,
        body: String,
        /// `Retry-After` in seconds, if the receiver sent one.
        retry_after_secs: Option<u64>,
    },
    /// No response: timeout, refused connection, DNS failure and so on.
    Error(String),
}

impl Outcome {
    pub fn response(status: u16) -> Self {
        Self::Response {
            status,
            body: String::new(),
            retry_after_secs: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Attempts in one cycle before the delivery is marked failed.
    pub max_attempts: i64,
    pub base_delay_ms: i64,
    pub max_delay_ms: i64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 12,
            base_delay_ms: 5_000,
            max_delay_ms: 3_600_000,
        }
    }
}

impl RetryPolicy {
    /// Delay before retry `n` (1 for the first retry):
    /// `min(base × 2^(n-1), max)` with equal jitter, so the result falls in
    /// `[delay / 2, delay]`. `jitter` is a number in `[0, 1]`.
    pub fn delay_ms(&self, retry: i64, jitter: f64) -> i64 {
        let exponent = u32::try_from((retry - 1).clamp(0, 62)).unwrap_or(62);
        let full = self
            .base_delay_ms
            .saturating_mul(2_i64.saturating_pow(exponent))
            .min(self.max_delay_ms);
        let half = full / 2;
        // The cast is exact for any delay a person would configure.
        #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
        let random = ((full - half) as f64 * jitter.clamp(0.0, 1.0)).round() as i64;
        half + random
    }

    /// Decides what happens after attempt number `attempt` (counted within
    /// the current cycle) produced `outcome` at time `now`.
    pub fn next(&self, outcome: &Outcome, attempt: i64, now: i64, jitter: f64) -> Next {
        let retry_after = match outcome {
            Outcome::Response { status, .. } if (200..300).contains(status) => {
                return Next::Succeeded;
            }
            // The receiver told us to stop.
            Outcome::Response { status: 410, .. } => return Next::Failed,
            Outcome::Response {
                status: 429 | 503,
                retry_after_secs: Some(secs),
                ..
            } => Some(
                i64::try_from(*secs)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(1000),
            ),
            _ => None,
        };
        if attempt >= self.max_attempts {
            return Next::Failed;
        }
        let delay = retry_after.map_or_else(
            || self.delay_ms(attempt, jitter),
            |ms| ms.min(self.max_delay_ms),
        );
        Next::RetryAt(now.saturating_add(delay))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const POLICY: RetryPolicy = RetryPolicy {
        max_attempts: 5,
        base_delay_ms: 1_000,
        max_delay_ms: 10_000,
    };
    const NOW: i64 = 1_000_000;

    #[test]
    fn delays_double_and_stop_at_the_cap() {
        let full: Vec<_> = (1..=6).map(|n| POLICY.delay_ms(n, 1.0)).collect();
        assert_eq!(full, vec![1_000, 2_000, 4_000, 8_000, 10_000, 10_000]);
    }

    #[test]
    fn equal_jitter_keeps_at_least_half_the_delay() {
        assert_eq!(POLICY.delay_ms(3, 0.0), 2_000);
        assert_eq!(POLICY.delay_ms(3, 0.5), 3_000);
        assert_eq!(POLICY.delay_ms(3, 1.0), 4_000);
        assert_eq!(POLICY.delay_ms(3, 7.0), 4_000, "jitter is clamped");
    }

    #[test]
    fn huge_retry_numbers_do_not_overflow() {
        assert_eq!(POLICY.delay_ms(10_000, 1.0), 10_000);
    }

    #[test]
    fn default_schedule_spans_one_to_two_and_a_half_hours() {
        let policy = RetryPolicy::default();
        let longest: i64 = (1..policy.max_attempts)
            .map(|n| policy.delay_ms(n, 1.0))
            .sum();
        let shortest: i64 = (1..policy.max_attempts)
            .map(|n| policy.delay_ms(n, 0.0))
            .sum();
        assert_eq!(longest, 5_000 * (2_i64.pow(10) - 1) + 3_600_000);
        assert_eq!(shortest, longest / 2);
        assert!(shortest > 60 * 60_000, "{shortest}");
        assert!(longest < 150 * 60_000, "{longest}");
    }

    #[test]
    fn any_2xx_succeeds() {
        for status in [200, 201, 202, 204, 299] {
            assert_eq!(
                POLICY.next(&Outcome::response(status), 1, NOW, 1.0),
                Next::Succeeded
            );
        }
    }

    #[test]
    fn gone_fails_at_once() {
        assert_eq!(
            POLICY.next(&Outcome::response(410), 1, NOW, 1.0),
            Next::Failed
        );
    }

    #[test]
    fn other_responses_and_errors_are_retried() {
        for outcome in [
            Outcome::response(500),
            Outcome::response(404),
            Outcome::response(302),
            Outcome::Error("timed out".into()),
        ] {
            assert_eq!(
                POLICY.next(&outcome, 2, NOW, 1.0),
                Next::RetryAt(NOW + 2_000),
                "{outcome:?}"
            );
        }
    }

    #[test]
    fn the_last_attempt_fails_the_delivery() {
        assert_eq!(
            POLICY.next(&Outcome::response(500), 4, NOW, 1.0),
            Next::RetryAt(NOW + 8_000)
        );
        assert_eq!(
            POLICY.next(&Outcome::response(500), 5, NOW, 1.0),
            Next::Failed
        );
    }

    #[test]
    fn retry_after_is_honoured_on_429_and_503() {
        for status in [429, 503] {
            let outcome = Outcome::Response {
                status,
                body: String::new(),
                retry_after_secs: Some(3),
            };
            assert_eq!(
                POLICY.next(&outcome, 1, NOW, 1.0),
                Next::RetryAt(NOW + 3_000)
            );
        }
    }

    #[test]
    fn retry_after_is_capped_and_ignored_on_other_statuses() {
        let long = Outcome::Response {
            status: 429,
            body: String::new(),
            retry_after_secs: Some(86_400),
        };
        assert_eq!(POLICY.next(&long, 1, NOW, 1.0), Next::RetryAt(NOW + 10_000));

        let on_500 = Outcome::Response {
            status: 500,
            body: String::new(),
            retry_after_secs: Some(3),
        };
        assert_eq!(
            POLICY.next(&on_500, 1, NOW, 1.0),
            Next::RetryAt(NOW + 1_000)
        );
    }

    #[test]
    fn retry_after_does_not_extend_the_attempt_limit() {
        let outcome = Outcome::Response {
            status: 503,
            body: String::new(),
            retry_after_secs: Some(1),
        };
        assert_eq!(POLICY.next(&outcome, 5, NOW, 1.0), Next::Failed);
    }
}
