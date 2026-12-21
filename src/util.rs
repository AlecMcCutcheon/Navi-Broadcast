use chrono::{DateTime, SecondsFormat, TimeZone, Utc};
use md5::{Digest, Md5};
use rand::distributions::Alphanumeric;
use rand::Rng;
use serde_json::Value;
use std::path::Path;

pub fn now_unix() -> i64 {
    Utc::now().timestamp()
}

pub fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

pub fn now_iso_ms() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Change time of a file. Unlike mtime, user tools cannot set it, so it catches
/// rewrites that kept the same size and modification time.
pub fn file_ctime(meta: &std::fs::Metadata) -> f64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.ctime() as f64 + meta.ctime_nsec() as f64 / 1_000_000_000.0
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        0.0
    }
}

pub fn ts_iso(ts: i64) -> String {
    Utc.timestamp_opt(ts, 0)
        .single()
        .map(|d: DateTime<Utc>| d.to_rfc3339_opts(SecondsFormat::Secs, true))
        .unwrap_or_else(now_iso)
}

pub fn random_hex(bytes: usize) -> String {
    let mut rng = rand::thread_rng();
    let data: Vec<u8> = (0..bytes).map(|_| rng.gen::<u8>()).collect();
    hex::encode(data)
}

/// Setup token shown in the container log, e.g. `A1B2-C3D4-E5F6`.
pub fn random_setup_token() -> String {
    let mut rng = rand::thread_rng();
    let part = |rng: &mut rand::rngs::ThreadRng| -> String {
        (0..4)
            .map(|_| rng.sample(Alphanumeric) as char)
            .collect::<String>()
            .to_uppercase()
    };
    format!("{}-{}-{}", part(&mut rng), part(&mut rng), part(&mut rng))
}

pub fn random_api_key() -> String {
    format!("nb_{}", random_hex(24))
}

pub fn md5_hex(text: &str) -> String {
    let mut hasher = Md5::new();
    hasher.update(text.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let left = a.as_bytes();
    let right = b.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in left.iter().zip(right.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

const PBKDF2_ROUNDS: u32 = 120_000;

pub fn hash_password(password: &str) -> String {
    let salt = random_hex(16);
    let salt_bytes = hex::decode(&salt).unwrap_or_default();
    let mut out = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(password.as_bytes(), &salt_bytes, PBKDF2_ROUNDS, &mut out);
    format!("pbkdf2${}${}${}", PBKDF2_ROUNDS, salt, hex::encode(out))
}

pub fn verify_password(password: &str, stored: &str) -> bool {
    let mut parts = stored.split('$');
    let scheme = parts.next().unwrap_or("");
    let rounds = parts.next().and_then(|v| v.parse::<u32>().ok()).unwrap_or(0);
    let salt = parts.next().unwrap_or("");
    let expected = parts.next().unwrap_or("");
    if scheme != "pbkdf2" || rounds == 0 || salt.is_empty() || expected.is_empty() {
        return false;
    }
    let salt_bytes = match hex::decode(salt) {
        Ok(v) => v,
        Err(_) => return false,
    };
    let mut out = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(password.as_bytes(), &salt_bytes, rounds, &mut out);
    constant_time_eq(&hex::encode(out), expected)
}

const INVALID_FS_CHARS: &[char] = &['\\', '/', ':', '*', '?', '"', '<', '>', '|'];

/// Turn text into one safe path component (same rule as Downtify's file naming).
pub fn sanitize_component(text: &str, fallback: &str) -> String {
    let cleaned: String = text
        .chars()
        .filter(|c| !c.is_control() && !INVALID_FS_CHARS.contains(c))
        .collect();
    let cleaned = cleaned.trim().trim_matches('.').trim();
    if cleaned.is_empty() {
        fallback.to_string()
    } else {
        cleaned.to_string()
    }
}

pub fn suffix_for_mime(mime: &str) -> &'static str {
    let value = mime.to_ascii_lowercase();
    if value.contains("flac") {
        "flac"
    } else if value.contains("mp4") || value.contains("m4a") || value.contains("aac") {
        "m4a"
    } else if value.contains("opus") {
        "opus"
    } else if value.contains("ogg") || value.contains("vorbis") {
        "ogg"
    } else if value.contains("wav") {
        "wav"
    } else if value.contains("aiff") || value.contains("aif") {
        "aiff"
    } else if value.contains("wma") {
        "wma"
    } else {
        "mp3"
    }
}

pub fn is_audio_path(relpath: &str) -> bool {
    let ext = Path::new(relpath)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    matches!(
        ext.as_str(),
        "mp3" | "flac" | "m4a" | "ogg" | "opus" | "wav" | "aac" | "aiff" | "ape" | "wv" | "wma"
    )
}

pub fn norm_text(text: &str) -> String {
    let lowered = text.to_lowercase().replace('&', " and ");
    let mut out = String::with_capacity(lowered.len());
    let mut space = false;
    for ch in lowered.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            out.push(ch);
            space = false;
        } else if !space {
            out.push(' ');
            space = true;
        }
    }
    out.trim().to_string()
}

pub fn duration_close(a: f64, b: f64, slack: f64) -> bool {
    if a <= 0.0 || b <= 0.0 {
        return true;
    }
    (a - b).abs() <= slack
}

// Loose JSON value helpers: iBroadcast mixes numbers and numeric strings.
pub fn val_str(v: &Value, key: &str) -> String {
    match v.get(key) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

pub fn val_i64(v: &Value, key: &str) -> i64 {
    match v.get(key) {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)).unwrap_or(0),
        Some(Value::String(s)) => s.trim().parse::<i64>().unwrap_or(0),
        Some(Value::Bool(b)) => {
            if *b {
                1
            } else {
                0
            }
        }
        _ => 0,
    }
}

pub fn val_f64(v: &Value, key: &str) -> f64 {
    match v.get(key) {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(Value::String(s)) => s.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    }
}

pub fn val_truthy(v: &Value, key: &str) -> bool {
    match v.get(key) {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        Some(Value::String(s)) => s == "1" || s.eq_ignore_ascii_case("true"),
        _ => false,
    }
}

pub fn val_id(v: &Value, key: &str) -> String {
    val_str(v, key)
}

pub fn clamp_u32(raw: &str, default: u32, max: u32) -> u32 {
    raw.trim().parse::<u32>().unwrap_or(default).min(max)
}

pub fn clamp_usize(raw: &str, default: usize) -> usize {
    raw.trim().parse::<usize>().unwrap_or(default)
}
