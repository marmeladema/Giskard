use serde::{Deserialize, Serialize};

use crate::ids::{InputId, lenient_input_id};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserAttachment {
    pub name: String,
    pub mime_type: String,
    pub size: u64,
    pub kind: AttachmentKind,
    #[serde(default)]
    pub data_base64: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentKind {
    Image,
    File,
}

/// User input sent to the agent (spec §4.5).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum UserInput {
    Text {
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        attachments: Vec<UserAttachment>,
        /// The id the server minted for this input (spec IN1). `None` for input Giskard did not
        /// submit (an external turn) and for turns written before ids existed.
        #[serde(default, deserialize_with = "lenient_input_id")]
        input_id: Option<InputId>,
    },
}

impl Serialize for UserInput {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        #[derive(Serialize)]
        struct PersistedAttachment<'a> {
            name: &'a str,
            mime_type: &'a str,
            size: u64,
            kind: &'a AttachmentKind,
        }

        #[derive(Serialize)]
        #[serde(tag = "type", rename_all = "snake_case")]
        enum PersistedUserInput<'a> {
            Text {
                text: &'a str,
                #[serde(skip_serializing_if = "Vec::is_empty")]
                attachments: Vec<PersistedAttachment<'a>>,
                #[serde(skip_serializing_if = "Option::is_none")]
                input_id: Option<&'a InputId>,
            },
        }

        match self {
            Self::Text {
                text,
                attachments,
                input_id,
            } => PersistedUserInput::Text {
                text,
                attachments: attachments
                    .iter()
                    .map(|attachment| PersistedAttachment {
                        name: &attachment.name,
                        mime_type: &attachment.mime_type,
                        size: attachment.size,
                        kind: &attachment.kind,
                    })
                    .collect(),
                input_id: input_id.as_ref(),
            }
            .serialize(serializer),
        }
    }
}

impl UserInput {
    pub fn text(s: impl Into<String>) -> Self {
        Self::text_with_attachments(s, Vec::new())
    }

    pub fn text_with_attachments(s: impl Into<String>, attachments: Vec<UserAttachment>) -> Self {
        Self::Text {
            text: s.into(),
            attachments,
            input_id: None,
        }
    }

    /// The same input, named by `input_id`.
    pub fn with_input_id(self, input_id: InputId) -> Self {
        match self {
            Self::Text {
                text, attachments, ..
            } => Self::Text {
                text,
                attachments,
                input_id: Some(input_id),
            },
        }
    }

    /// The id the server minted for this input, if it was given one.
    pub fn input_id(&self) -> Option<InputId> {
        match self {
            Self::Text { input_id, .. } => *input_id,
        }
    }

    /// Returns the text content if this is a `Text` variant.
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text { text, .. } => Some(text),
        }
    }

    pub fn attachments(&self) -> &[UserAttachment] {
        match self {
            Self::Text { attachments, .. } => attachments,
        }
    }

    pub fn without_attachment_data(&self) -> Self {
        match self {
            Self::Text {
                text,
                attachments,
                input_id,
            } => Self::Text {
                input_id: *input_id,
                text: text.clone(),
                attachments: attachments
                    .iter()
                    .map(|attachment| UserAttachment {
                        name: attachment.name.clone(),
                        mime_type: attachment.mime_type.clone(),
                        size: attachment.size,
                        kind: attachment.kind.clone(),
                        data_base64: String::new(),
                    })
                    .collect(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_input_text() {
        let input = UserInput::text("Hello");
        assert_eq!(input.as_text(), Some("Hello"));
    }

    #[test]
    fn user_input_serde() {
        let input = UserInput::text_with_attachments(
            "Refactor the auth module",
            vec![UserAttachment {
                name: "diagram.png".into(),
                mime_type: "image/png".into(),
                size: 12,
                kind: AttachmentKind::Image,
                data_base64: "aW1hZ2U=".into(),
            }],
        );
        let json = serde_json::to_string(&input).unwrap();
        assert!(!json.contains("aW1hZ2U="));
        let back: UserInput = serde_json::from_str(&json).unwrap();
        assert_eq!(back.as_text(), input.as_text());
        assert_eq!(back.attachments().len(), 1);
        assert_eq!(back.attachments()[0].data_base64, "");
    }

    #[test]
    fn attachment_serde_includes_transient_bytes_for_wire_messages() {
        let attachment = UserAttachment {
            name: "diagram.png".into(),
            mime_type: "image/png".into(),
            size: 5,
            kind: AttachmentKind::Image,
            data_base64: "aW1hZ2U=".into(),
        };

        let json = serde_json::to_string(&attachment).unwrap();
        assert!(json.contains("aW1hZ2U="));
        assert_eq!(
            serde_json::from_str::<UserAttachment>(&json).unwrap(),
            attachment
        );
    }

    #[test]
    fn attachment_data_can_be_redacted_without_mutating_the_input() {
        let input = UserInput::text_with_attachments(
            "Inspect this",
            vec![UserAttachment {
                name: "diagram.png".into(),
                mime_type: "image/png".into(),
                size: 5,
                kind: AttachmentKind::Image,
                data_base64: "aW1hZ2U=".into(),
            }],
        );

        let redacted = input.without_attachment_data();
        assert_eq!(input.attachments()[0].data_base64, "aW1hZ2U=");
        assert!(redacted.attachments()[0].data_base64.is_empty());
    }

    #[test]
    fn the_input_id_round_trips_and_is_left_out_when_absent() {
        let id = InputId::new();
        let input = UserInput::text("go").with_input_id(id);
        let json = serde_json::to_value(&input).unwrap();
        assert_eq!(json["input_id"], id.to_string());
        assert_eq!(serde_json::from_value::<UserInput>(json).unwrap(), input);

        let json = serde_json::to_value(UserInput::text("go")).unwrap();
        assert!(json.get("input_id").is_none());
        assert_eq!(
            serde_json::from_value::<UserInput>(json)
                .unwrap()
                .input_id(),
            None
        );
    }

    #[test]
    fn an_input_id_that_does_not_parse_reads_as_none_and_keeps_the_input() {
        for bad in [
            serde_json::json!("NOT-AN-ID"),
            serde_json::json!(7),
            serde_json::Value::Null,
        ] {
            let input: UserInput = serde_json::from_value(serde_json::json!({
                "type": "text", "text": "go", "input_id": bad,
            }))
            .unwrap();
            assert_eq!(input.as_text(), Some("go"));
            assert_eq!(input.input_id(), None);
        }
    }

    #[test]
    fn old_user_input_text_deserializes_without_attachments() {
        let input: UserInput =
            serde_json::from_str(r#"{"type":"text","text":"Refactor the auth module"}"#).unwrap();
        assert_eq!(input.as_text(), Some("Refactor the auth module"));
        assert!(input.attachments().is_empty());
    }
}
