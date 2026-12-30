use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use chrono::{DateTime, SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

pub fn build_http_client(
    timeout_secs: u64,
    proxy_url: Option<&str>,
) -> Result<reqwest::Client, String> {
    if timeout_secs == 0 {
        return Err("timeout_secs must be > 0".to_string());
    }
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .connect_timeout(Duration::from_secs(timeout_secs.min(10)))
        .user_agent("borrow_mon/0.1");

    if let Some(raw_proxy) = proxy_url {
        let trimmed = raw_proxy.trim();
        if !trimmed.is_empty() {
            let proxy = reqwest::Proxy::all(trimmed)
                .map_err(|e| format!("invalid proxy url {trimmed:?}: {e}"))?;
            builder = builder.proxy(proxy);
        }
    }

    builder
        .build()
        .map_err(|e| format!("failed to build http client: {e}"))
}

fn hmac_sha256_bytes(secret: &str, payload: &str) -> Result<[u8; 32], String> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|e| format!("hmac key init failed: {e}"))?;
    mac.update(payload.as_bytes());
    Ok(mac.finalize().into_bytes().into())
}

pub fn hmac_sha256_hex(secret: &str, payload: &str) -> Result<String, String> {
    let digest = hmac_sha256_bytes(secret, payload)?;
    Ok(hex::encode(digest))
}

pub fn hmac_sha256_base64(secret: &str, payload: &str) -> Result<String, String> {
    let digest = hmac_sha256_bytes(secret, payload)?;
    Ok(BASE64_STD.encode(digest))
}

pub fn okx_iso_timestamp(now_ms: u64) -> Result<String, String> {
    let ms = i64::try_from(now_ms).map_err(|_| format!("timestamp overflow: {now_ms}"))?;
    let dt: DateTime<Utc> = DateTime::<Utc>::from_timestamp_millis(ms)
        .ok_or_else(|| format!("out-of-range timestamp ms: {now_ms}"))?;
    Ok(dt.to_rfc3339_opts(SecondsFormat::Millis, true))
}

pub fn url_encode_param(raw: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(raw.len());
    for &b in raw.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(b >> 4)]));
            out.push(char::from(HEX[usize::from(b & 0x0F)]));
        }
    }
    out
}

pub fn backoff_delay_ms(consecutive_failures: u32, base_ms: u64, max_ms: u64) -> u64 {
    if max_ms == 0 || base_ms == 0 {
        return 0;
    }
    let exp = consecutive_failures.saturating_sub(1).min(63);
    let factor = 1_u64 << exp;
    base_ms.saturating_mul(factor).min(max_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_rfc4231_and_exchange_vectors() {
        // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        let hex_sig = hmac_sha256_hex("Jefe", "what do ya want for nothing?").unwrap();
        assert_eq!(
            hex_sig,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        let b64_sig = hmac_sha256_base64("Jefe", "what do ya want for nothing?").unwrap();
        assert_eq!(b64_sig, "W9zBRr9gdU5qBCQmCJV1x1oAPwidJzmDnexYuWTsOEM=");

        // Classic vector: key = "key", payload = "The quick brown fox jumps over the lazy dog"
        let fox_hex =
            hmac_sha256_hex("key", "The quick brown fox jumps over the lazy dog").unwrap();
        assert_eq!(
            fox_hex,
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
        let fox_b64 =
            hmac_sha256_base64("key", "The quick brown fox jumps over the lazy dog").unwrap();
        assert_eq!(fox_b64, "97yD9DBThCSxMpjmqm+xQ+9NWaFJRhdZl0edvC0aPNg=");
    }

    #[test]
    fn okx_iso_timestamp_formats_millis_deterministically() {
        assert_eq!(okx_iso_timestamp(0).unwrap(), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            okx_iso_timestamp(1_704_067_200_005).unwrap(),
            "2024-01-01T00:00:00.005Z"
        );
        assert_eq!(
            okx_iso_timestamp(1_704_067_200_123).unwrap(),
            "2024-01-01T00:00:00.123Z"
        );
        assert!(okx_iso_timestamp(u64::MAX).is_err());
    }

    #[test]
    fn backoff_delay_scales_exponentially_and_never_overflows() {
        assert_eq!(backoff_delay_ms(0, 1_000, 30_000), 1_000);
        assert_eq!(backoff_delay_ms(1, 1_000, 30_000), 1_000);
        assert_eq!(backoff_delay_ms(2, 1_000, 30_000), 2_000);
        assert_eq!(backoff_delay_ms(3, 1_000, 30_000), 4_000);
        assert_eq!(backoff_delay_ms(4, 1_000, 30_000), 8_000);
        assert_eq!(backoff_delay_ms(5, 1_000, 30_000), 16_000);
        assert_eq!(backoff_delay_ms(6, 1_000, 30_000), 30_000);
        assert_eq!(backoff_delay_ms(u32::MAX, u64::MAX, 60_000), 60_000);
        assert_eq!(backoff_delay_ms(1, 50_000, 10_000), 10_000);
        assert_eq!(backoff_delay_ms(3, 0, 10_000), 0);
        assert_eq!(backoff_delay_ms(3, 1_000, 0), 0);
    }

    #[test]
    fn build_http_client_validates_timeout_and_proxy() {
        assert!(build_http_client(0, None).is_err());
        assert!(build_http_client(10, None).is_ok());
        assert!(build_http_client(10, Some("   ")).is_ok());
        assert!(build_http_client(10, Some("http://127.0.0.1:7890")).is_ok());
        assert!(build_http_client(10, Some("://bad-proxy")).is_err());
        assert_eq!(url_encode_param("USDT"), "USDT");
        assert_eq!(
            url_encode_param("币安人生"),
            "%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9F"
        );
    }
}
