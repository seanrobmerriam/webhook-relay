//! Request signing following the Standard Webhooks specification
//! (<https://www.standardwebhooks.com/>).
//!
//! The signed content is `{msg_id}.{timestamp}.{body}`, the MAC is
//! HMAC-SHA256 keyed with the base64-decoded secret, and the header value is
//! `v1,{base64(mac)}`. A header may carry several space-separated signatures
//! (during secret rotation); any match is accepted.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

pub const SECRET_PREFIX: &str = "whsec_";
const SIGNATURE_VERSION: &str = "v1";

/// How far a receiver should let `webhook-timestamp` drift from its clock.
pub const DEFAULT_TOLERANCE_SECS: i64 = 5 * 60;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum SigningError {
    #[error("secret is not valid base64 after the whsec_ prefix")]
    InvalidSecret,
    #[error("timestamp is outside the allowed tolerance")]
    TimestampOutOfRange,
    #[error("no signature matched")]
    NoMatchingSignature,
}

/// Creates a new random secret: `whsec_` and 24 random bytes in base64.
pub fn generate_secret() -> String {
    let mut bytes = [0u8; 24];
    rand::fill(&mut bytes);
    format!("{SECRET_PREFIX}{}", STANDARD.encode(bytes))
}

fn mac(
    secret: &str,
    msg_id: &str,
    timestamp: i64,
    body: &[u8],
) -> Result<HmacSha256, SigningError> {
    let encoded = secret.strip_prefix(SECRET_PREFIX).unwrap_or(secret);
    let key = STANDARD
        .decode(encoded)
        .map_err(|_| SigningError::InvalidSecret)?;
    let mut mac = HmacSha256::new_from_slice(&key).map_err(|_| SigningError::InvalidSecret)?;
    mac.update(msg_id.as_bytes());
    mac.update(b".");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    Ok(mac)
}

/// Returns the `webhook-signature` header value for one request.
pub fn sign(
    secret: &str,
    msg_id: &str,
    timestamp: i64,
    body: &[u8],
) -> Result<String, SigningError> {
    let tag = mac(secret, msg_id, timestamp, body)?
        .finalize()
        .into_bytes();
    Ok(format!("{SIGNATURE_VERSION},{}", STANDARD.encode(tag)))
}

/// Checks a received request the way a receiver should: the timestamp must be
/// within `tolerance_secs` of `now_secs`, and one of the `v1` signatures in
/// the header must match. Comparison is constant time.
pub fn verify(
    secret: &str,
    msg_id: &str,
    timestamp: i64,
    body: &[u8],
    signature_header: &str,
    now_secs: i64,
    tolerance_secs: i64,
) -> Result<(), SigningError> {
    if (now_secs - timestamp).abs() > tolerance_secs {
        return Err(SigningError::TimestampOutOfRange);
    }
    let expected = mac(secret, msg_id, timestamp, body)?;
    let matched = signature_header
        .split_whitespace()
        .filter_map(|part| part.split_once(','))
        .filter(|(version, _)| *version == SIGNATURE_VERSION)
        .filter_map(|(_, sig)| STANDARD.decode(sig).ok())
        .any(|sig| expected.clone().verify_slice(&sig).is_ok());
    if matched {
        Ok(())
    } else {
        Err(SigningError::NoMatchingSignature)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Test vector published with the Standard Webhooks reference libraries.
    const SECRET: &str = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
    const MSG_ID: &str = "msg_p5jXN8AQM9LWM0D4loKWxJek";
    const TIMESTAMP: i64 = 1_614_265_330;
    const BODY: &[u8] = br#"{"test": 2432232314}"#;
    const EXPECTED: &str = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=";

    #[test]
    fn matches_the_standard_webhooks_test_vector() {
        assert_eq!(sign(SECRET, MSG_ID, TIMESTAMP, BODY).unwrap(), EXPECTED);
    }

    #[test]
    fn verifies_a_valid_signature() {
        assert_eq!(
            verify(SECRET, MSG_ID, TIMESTAMP, BODY, EXPECTED, TIMESTAMP, 300),
            Ok(())
        );
    }

    #[test]
    fn accepts_any_matching_signature_in_a_rotated_header() {
        let header = format!("v1,bm90IGl0 {EXPECTED}");
        assert_eq!(
            verify(SECRET, MSG_ID, TIMESTAMP, BODY, &header, TIMESTAMP, 300),
            Ok(())
        );
    }

    #[test]
    fn rejects_a_tampered_body() {
        let err = verify(
            SECRET,
            MSG_ID,
            TIMESTAMP,
            br#"{"test": 1}"#,
            EXPECTED,
            TIMESTAMP,
            300,
        );
        assert_eq!(err, Err(SigningError::NoMatchingSignature));
    }

    #[test]
    fn rejects_a_different_message_id() {
        let err = verify(
            SECRET,
            "msg_other",
            TIMESTAMP,
            BODY,
            EXPECTED,
            TIMESTAMP,
            300,
        );
        assert_eq!(err, Err(SigningError::NoMatchingSignature));
    }

    #[test]
    fn rejects_unknown_signature_versions() {
        let header = EXPECTED.replacen("v1,", "v2,", 1);
        let err = verify(SECRET, MSG_ID, TIMESTAMP, BODY, &header, TIMESTAMP, 300);
        assert_eq!(err, Err(SigningError::NoMatchingSignature));
    }

    #[test]
    fn rejects_timestamps_outside_the_tolerance() {
        let err = verify(
            SECRET,
            MSG_ID,
            TIMESTAMP,
            BODY,
            EXPECTED,
            TIMESTAMP + 301,
            300,
        );
        assert_eq!(err, Err(SigningError::TimestampOutOfRange));
        let err = verify(
            SECRET,
            MSG_ID,
            TIMESTAMP,
            BODY,
            EXPECTED,
            TIMESTAMP - 301,
            300,
        );
        assert_eq!(err, Err(SigningError::TimestampOutOfRange));
    }

    #[test]
    fn rejects_a_malformed_secret() {
        assert_eq!(
            sign("whsec_***", MSG_ID, TIMESTAMP, BODY),
            Err(SigningError::InvalidSecret)
        );
    }

    #[test]
    fn generated_secrets_are_unique_and_usable() {
        let a = generate_secret();
        let b = generate_secret();
        assert_ne!(a, b);
        assert!(a.starts_with(SECRET_PREFIX));
        let sig = sign(&a, MSG_ID, TIMESTAMP, BODY).unwrap();
        assert_eq!(
            verify(&a, MSG_ID, TIMESTAMP, BODY, &sig, TIMESTAMP, 300),
            Ok(())
        );
    }
}
