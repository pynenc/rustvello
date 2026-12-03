//! Payloads: the values Rustvello stores for a task (arguments, results,
//! retry carries, workflow data).
//!
//! A payload is the serialized text of one value. Small values stay
//! [`Payload::Inline`] in the record that uses them. Larger ones are kept in
//! the payload store and the record holds a [`PayloadRef`] instead: the
//! value's SHA-256 digest, its size and how it is compressed. The payload
//! layer (`rustvello_core::payload::PayloadManager`) decides which, so no
//! backend ever stores a value larger than the inline threshold in a record.
//!
//! A payload's identity is its digest, whether inline or stored, so moving a
//! value out of a record never changes a call id.

use std::borrow::Cow;
use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// How the stored bytes of a payload are compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
    /// Stored as is (the value did not shrink).
    #[default]
    None,
    /// Zstandard.
    Zstd,
}

impl Codec {
    /// Stable lowercase name, as stored.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Zstd => "zstd",
        }
    }

    /// Parse a stored name.
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "none" => Some(Self::None),
            "zstd" => Some(Self::Zstd),
            _ => None,
        }
    }
}

/// A reference to a value kept in the payload store.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PayloadRef {
    /// Lowercase hex SHA-256 of the uncompressed value.
    pub digest: String,
    /// Size of the uncompressed value, in bytes.
    pub size: u64,
    /// Size of the stored (possibly compressed) bytes.
    pub stored_size: u64,
    /// Compression of the stored bytes.
    pub codec: Codec,
}

/// One stored value: inline text, or a reference to the payload store.
///
/// Serializes untagged: an inline value is a plain string, a stored one an
/// object with `digest`, `size`, `stored_size` and `codec`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Payload {
    /// The serialized value itself (small values).
    Inline(String),
    /// A value kept in the payload store.
    Stored(PayloadRef),
}

/// Prefix of [`Payload::encode_text`] for an inline value.
const TEXT_INLINE: &str = "i:";
/// Prefix of [`Payload::encode_text`] for a stored value.
const TEXT_STORED: &str = "r:";

impl Payload {
    /// An inline payload.
    pub fn inline(text: impl Into<String>) -> Self {
        Self::Inline(text.into())
    }

    /// The inline text, if this payload is inline.
    pub fn as_inline(&self) -> Option<&str> {
        match self {
            Self::Inline(text) => Some(text),
            Self::Stored(_) => None,
        }
    }

    /// The reference, if this payload is stored.
    pub fn as_stored(&self) -> Option<&PayloadRef> {
        match self {
            Self::Inline(_) => None,
            Self::Stored(reference) => Some(reference),
        }
    }

    /// Whether the value is in the payload store.
    pub fn is_stored(&self) -> bool {
        matches!(self, Self::Stored(_))
    }

    /// Size of the uncompressed value, in bytes.
    pub fn size(&self) -> u64 {
        match self {
            Self::Inline(text) => text.len() as u64,
            Self::Stored(reference) => reference.size,
        }
    }

    /// Lowercase hex SHA-256 of the value (computed for inline values).
    pub fn digest(&self) -> Cow<'_, str> {
        match self {
            Self::Inline(text) => Cow::Owned(digest_of(text.as_bytes())),
            Self::Stored(reference) => Cow::Borrowed(&reference.digest),
        }
    }

    /// Encode for a text column: `i:<value>` or `r:<reference as JSON>`.
    ///
    /// Inline text is kept as is (no escaping), so a backend that stores text
    /// does not encode a value twice.
    pub fn encode_text(&self) -> String {
        match self {
            Self::Inline(text) => {
                let mut out = String::with_capacity(TEXT_INLINE.len() + text.len());
                out.push_str(TEXT_INLINE);
                out.push_str(text);
                out
            }
            Self::Stored(reference) => {
                let json = serde_json::to_string(reference)
                    .unwrap_or_else(|_| unreachable!("a PayloadRef always serializes"));
                format!("{TEXT_STORED}{json}")
            }
        }
    }

    /// Decode what [`Self::encode_text`] produced.
    pub fn decode_text(text: &str) -> Result<Self, PayloadDecodeError> {
        if let Some(inline) = text.strip_prefix(TEXT_INLINE) {
            return Ok(Self::Inline(inline.to_owned()));
        }
        if let Some(json) = text.strip_prefix(TEXT_STORED) {
            return serde_json::from_str(json)
                .map(Self::Stored)
                .map_err(|e| PayloadDecodeError(e.to_string()));
        }
        Err(PayloadDecodeError(format!(
            "stored payload text starts with neither {TEXT_INLINE:?} nor {TEXT_STORED:?}"
        )))
    }

    /// A short form for logs and lists: inline text cut to `max_chars`
    /// characters, or `<stored 14.1 MB, sha256 1a2b3c4d…>`.
    pub fn preview(&self, max_chars: usize) -> String {
        match self {
            Self::Inline(text) => match text.char_indices().nth(max_chars) {
                Some((end, _)) => format!("{}...", &text[..end]),
                None => text.clone(),
            },
            Self::Stored(reference) => format!(
                "<stored {}, sha256 {}…>",
                human_size(reference.size),
                &reference.digest[..reference.digest.len().min(12)]
            ),
        }
    }
}

impl From<String> for Payload {
    fn from(text: String) -> Self {
        Self::Inline(text)
    }
}

impl From<&str> for Payload {
    fn from(text: &str) -> Self {
        Self::Inline(text.to_owned())
    }
}

impl From<PayloadRef> for Payload {
    fn from(reference: PayloadRef) -> Self {
        Self::Stored(reference)
    }
}

impl PartialEq<str> for Payload {
    fn eq(&self, other: &str) -> bool {
        self.as_inline() == Some(other)
    }
}

impl PartialEq<&str> for Payload {
    fn eq(&self, other: &&str) -> bool {
        self.as_inline() == Some(*other)
    }
}

impl PartialEq<String> for Payload {
    fn eq(&self, other: &String) -> bool {
        self.as_inline() == Some(other.as_str())
    }
}

impl fmt::Display for Payload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inline(text) => f.write_str(text),
            Self::Stored(_) => f.write_str(&self.preview(0)),
        }
    }
}

/// A stored payload text that [`Payload::decode_text`] cannot read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayloadDecodeError(pub String);

impl fmt::Display for PayloadDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid stored payload: {}", self.0)
    }
}

impl std::error::Error for PayloadDecodeError {}

/// Lowercase hex SHA-256 of `bytes`.
pub fn digest_of(bytes: &[u8]) -> String {
    crate::hex::lower_hex(&Sha256::digest(bytes))
}

/// `1.5 KB`, `14.1 MB`: decimal units, one decimal.
pub fn human_size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    #[allow(clippy::cast_precision_loss)]
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1000.0 && unit < UNITS.len() - 1 {
        value /= 1000.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored() -> Payload {
        Payload::Stored(PayloadRef {
            digest: digest_of(b"big"),
            size: 14_100_000,
            stored_size: 1_200_000,
            codec: Codec::Zstd,
        })
    }

    #[test]
    fn inline_serializes_as_plain_string() {
        let json = serde_json::to_string(&Payload::inline("{\"a\":1}")).unwrap();
        assert_eq!(json, r#""{\"a\":1}""#);
        let back: Payload = serde_json::from_str(&json).unwrap();
        assert_eq!(back, Payload::inline("{\"a\":1}"));
    }

    #[test]
    fn stored_round_trips_through_json() {
        let json = serde_json::to_string(&stored()).unwrap();
        assert!(json.contains("\"codec\":\"zstd\""));
        let back: Payload = serde_json::from_str(&json).unwrap();
        assert_eq!(back, stored());
    }

    #[test]
    fn text_encoding_round_trips_and_keeps_inline_raw() {
        let inline = Payload::inline("\"quoted\" r:not-a-ref");
        assert_eq!(inline.encode_text(), "i:\"quoted\" r:not-a-ref");
        assert_eq!(Payload::decode_text(&inline.encode_text()).unwrap(), inline);
        assert_eq!(
            Payload::decode_text(&stored().encode_text()).unwrap(),
            stored()
        );
        assert!(Payload::decode_text("plain").is_err());
    }

    #[test]
    fn digest_is_the_same_inline_or_stored() {
        let inline = Payload::inline("big");
        assert_eq!(inline.digest(), stored().digest());
    }

    #[test]
    fn preview_cuts_on_char_boundaries() {
        assert_eq!(Payload::inline("日本語テスト").preview(2), "日本...");
        assert_eq!(Payload::inline("ab").preview(5), "ab");
        assert!(stored().preview(5).starts_with("<stored 14.1 MB, sha256 "));
    }

    #[test]
    fn human_sizes() {
        assert_eq!(human_size(999), "999 B");
        assert_eq!(human_size(17_393_802), "17.4 MB");
    }
}
