use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// ULID-backed project identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProjectId(pub ulid::Ulid);

/// ULID-backed thread identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ThreadId(pub ulid::Ulid);

/// ULID-backed turn identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TurnId(pub ulid::Ulid);

/// Giskard-owned item identifier (spec §4.5, B2).
///
/// ULID-backed and stable across resume. The harness-native item id lives in a separate
/// `harness_item_id` field on `Item`/`ItemStart`, so persistence, the diff viewer, and the code
/// overlay never depend on the stability of Codex item ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ItemId(pub ulid::Ulid);

/// Identity of one piece of user input Giskard submitted: a turn's prompt or a steer.
///
/// Minted by the server (never by a client or an adapter) as a random v4 UUID, carried to the
/// agent and back on the `UserMessage` item that echoes it, so the browser can tell which of its
/// sends an echo answers. It correlates live state only: a persisted copy exists because the types
/// carrying it are persisted, and nothing may come to depend on it (spec IN1).
///
/// Serialized as the canonical lowercase hyphenated string. [`FromStr`] accepts only that form of
/// a v4 UUID, since it is applied to what an agent echoes, where anything else is not an id
/// Giskard minted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InputId(uuid::Uuid);

/// Opaque identity for immutable diff content captured during one turn.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DiffId(pub String);

/// Harness-native approval request identifier (opaque string; short-lived, not persisted).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ApprovalId(pub String);

/// Harness-native server request identifier (opaque string; short-lived, not persisted).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServerRequestId(pub String);

// --- Display impls ---

impl fmt::Display for ProjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl fmt::Display for ThreadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl fmt::Display for TurnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl fmt::Display for ItemId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl fmt::Display for InputId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0.hyphenated(), f)
    }
}
impl fmt::Display for DiffId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl fmt::Display for ApprovalId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl fmt::Display for ServerRequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

// --- Constructors ---

impl ProjectId {
    pub fn new() -> Self {
        Self(ulid::Ulid::generate())
    }
}
impl ThreadId {
    pub fn new() -> Self {
        Self(ulid::Ulid::generate())
    }
}
impl TurnId {
    pub fn new() -> Self {
        Self(ulid::Ulid::generate())
    }
}

impl FromStr for ProjectId {
    type Err = ulid::DecodeError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(ulid::Ulid::from_string(s)?))
    }
}
impl FromStr for ThreadId {
    type Err = ulid::DecodeError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(ulid::Ulid::from_string(s)?))
    }
}
impl FromStr for TurnId {
    type Err = ulid::DecodeError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(ulid::Ulid::from_string(s)?))
    }
}
impl ItemId {
    /// Mint a fresh Giskard-owned item id.
    pub fn new() -> Self {
        Self(ulid::Ulid::generate())
    }
}
impl DiffId {
    /// Mint a fresh identity for newly captured content.
    pub fn new() -> Self {
        Self(ulid::Ulid::generate().to_string())
    }

    /// Build a deterministic identity, used when projecting legacy inline content.
    pub fn from_digest(digest: impl Into<String>) -> Self {
        Self(digest.into())
    }
}

impl Default for DiffId {
    fn default() -> Self {
        Self::new()
    }
}
impl FromStr for ItemId {
    type Err = ulid::DecodeError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(ulid::Ulid::from_string(s)?))
    }
}
impl InputId {
    /// Mint a fresh, random input id. Only the server mints ids for user input.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4())
    }
}

/// Why a string is not an [`InputId`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a canonical lowercase hyphenated v4 UUID: {0:?}")]
pub struct InputIdParseError(String);

impl FromStr for InputId {
    type Err = InputIdParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let invalid = || InputIdParseError(s.to_owned());
        let uuid = uuid::Uuid::try_parse(s).map_err(|_| invalid())?;
        if uuid.get_version_num() != 4 || uuid.hyphenated().to_string() != s {
            return Err(invalid());
        }
        Ok(Self(uuid))
    }
}

impl Serialize for InputId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for InputId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// Reads an optional persisted [`InputId`] without letting a bad one refuse its whole record.
///
/// Used with `#[serde(default, deserialize_with = ...)]` on the persisted fields: a value that is
/// not an id Giskard would have written becomes `None` with a warning, so the `user_input` or
/// `item` record around it still reads (spec 1.108, BR1–BR2).
pub fn lenient_input_id<'de, D>(deserializer: D) -> Result<Option<InputId>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    let Some(value) = value else {
        return Ok(None);
    };
    match value.as_str().map(InputId::from_str) {
        Some(Ok(id)) => Ok(Some(id)),
        Some(Err(error)) => {
            tracing::warn!(%error, "dropping an input id that does not parse; the record is kept");
            Ok(None)
        }
        None => {
            tracing::warn!(
                value_kind = json_kind(&value),
                "dropping an input id that is not a string; the record is kept"
            );
            Ok(None)
        }
    }
}

fn json_kind(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

impl ApprovalId {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
}
impl ServerRequestId {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
}

impl Default for ProjectId {
    fn default() -> Self {
        Self::new()
    }
}
impl Default for ThreadId {
    fn default() -> Self {
        Self::new()
    }
}
impl Default for TurnId {
    fn default() -> Self {
        Self::new()
    }
}
impl Default for ItemId {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod input_id_tests {
    use super::*;

    const CANONICAL: &str = "3f2b8c1e-5d4a-4e6f-9a7b-1c2d3e4f5a6b";

    #[test]
    fn a_minted_id_is_a_canonical_v4_and_parses_back() {
        let id = InputId::new();
        let text = id.to_string();
        assert_eq!(text.len(), 36);
        assert_eq!(text, text.to_lowercase());
        assert_eq!(text.parse::<InputId>().unwrap(), id);
        assert_ne!(InputId::new(), id);
    }

    #[test]
    fn only_the_canonical_v4_form_parses() {
        assert!(CANONICAL.parse::<InputId>().is_ok());
        for rejected in [
            CANONICAL.to_uppercase(),
            CANONICAL.replace('-', ""),
            format!("{{{CANONICAL}}}"),
            format!("urn:uuid:{CANONICAL}"),
            // v7
            "018f3c2a-7b1d-7c3e-8f4a-5b6c7d8e9f0a".into(),
            String::new(),
            "not-an-id".into(),
        ] {
            assert!(
                rejected.parse::<InputId>().is_err(),
                "{rejected:?} must not parse"
            );
        }
    }

    #[test]
    fn serializes_as_its_string() {
        let id: InputId = CANONICAL.parse().unwrap();
        assert_eq!(serde_json::to_value(id).unwrap(), CANONICAL);
        assert_eq!(
            serde_json::from_value::<InputId>(serde_json::json!(CANONICAL)).unwrap(),
            id
        );
        assert!(serde_json::from_value::<InputId>(serde_json::json!("ABC")).is_err());
    }
}
