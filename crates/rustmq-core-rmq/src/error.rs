use std::fmt;

use rustmq_common::RustMqError;

/// AMQP 0-9-1 reply codes (soft channel errors vs hard connection errors).
pub mod reply_code {
    pub const REPLY_SUCCESS: u16 = 200;

    // Channel soft errors
    pub const CONTENT_TOO_LARGE: u16 = 311;
    pub const NO_ROUTE: u16 = 312;
    pub const NO_CONSUMERS: u16 = 313;
    pub const ACCESS_REFUSED: u16 = 403;
    pub const NOT_FOUND: u16 = 404;
    pub const RESOURCE_LOCKED: u16 = 405;
    pub const PRECONDITION_FAILED: u16 = 406;

    // Connection hard errors
    pub const CONNECTION_FORCED: u16 = 320;
    pub const INVALID_PATH: u16 = 402;
    pub const FRAME_ERROR: u16 = 501;
    pub const SYNTAX_ERROR: u16 = 502;
    pub const COMMAND_INVALID: u16 = 503;
    pub const CHANNEL_ERROR: u16 = 504;
    pub const UNEXPECTED_FRAME: u16 = 505;
    pub const RESOURCE_ERROR: u16 = 506;
    pub const NOT_ALLOWED: u16 = 530;
    pub const NOT_IMPLEMENTED: u16 = 540;
    pub const INTERNAL_ERROR: u16 = 541;
}

pub type RmqResult<T> = std::result::Result<T, AmqpError>;

/// AMQP 0-9-1 protocol or broker error carrying exact reply code and scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AmqpError {
    pub code: u16,
    pub text: String,
    pub class_id: u16,
    pub method_id: u16,
    /// `true` => Channel soft error (`Channel.Close`); `false` => Connection hard error (`Connection.Close`).
    pub is_soft: bool,
}

impl AmqpError {
    pub fn soft(code: u16, class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self {
            code,
            text: text.into(),
            class_id,
            method_id,
            is_soft: true,
        }
    }

    pub fn hard(code: u16, class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self {
            code,
            text: text.into(),
            class_id,
            method_id,
            is_soft: false,
        }
    }

    pub fn access_refused(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::soft(reply_code::ACCESS_REFUSED, class_id, method_id, text)
    }

    pub fn not_found(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::soft(reply_code::NOT_FOUND, class_id, method_id, text)
    }

    pub fn resource_locked(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::soft(reply_code::RESOURCE_LOCKED, class_id, method_id, text)
    }

    pub fn precondition_failed(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::soft(reply_code::PRECONDITION_FAILED, class_id, method_id, text)
    }

    pub fn invalid_path(text: impl Into<String>) -> Self {
        Self::hard(reply_code::INVALID_PATH, 10, 40, text)
    }

    pub fn not_allowed(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::hard(reply_code::NOT_ALLOWED, class_id, method_id, text)
    }

    pub fn frame_error(text: impl Into<String>) -> Self {
        Self::hard(reply_code::FRAME_ERROR, 0, 0, text)
    }

    pub fn syntax_error(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::hard(reply_code::SYNTAX_ERROR, class_id, method_id, text)
    }

    pub fn command_invalid(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::hard(reply_code::COMMAND_INVALID, class_id, method_id, text)
    }

    pub fn channel_error(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::hard(reply_code::CHANNEL_ERROR, class_id, method_id, text)
    }

    pub fn unexpected_frame(text: impl Into<String>) -> Self {
        Self::hard(reply_code::UNEXPECTED_FRAME, 0, 0, text)
    }

    pub fn not_implemented(class_id: u16, method_id: u16, text: impl Into<String>) -> Self {
        Self::hard(reply_code::NOT_IMPLEMENTED, class_id, method_id, text)
    }

    pub fn internal(text: impl Into<String>) -> Self {
        Self::hard(reply_code::INTERNAL_ERROR, 0, 0, text)
    }

    pub fn into_rustmq_error(self) -> RustMqError {
        RustMqError::Protocol(format!("AMQP {} {}", self.code, self.text))
    }
}

impl fmt::Display for AmqpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "AMQP {} ({}.{}): {}",
            self.code, self.class_id, self.method_id, self.text
        )
    }
}

impl std::error::Error for AmqpError {}

impl From<RustMqError> for AmqpError {
    fn from(err: RustMqError) -> Self {
        Self::internal(err.to_string())
    }
}
