use std::borrow::Cow;

use crate::websocket::types::{subscription::SubscriptionId, ws::WsOut};

pub type WsResult<T> = Result<T, WsError>;

#[derive(Debug, thiserror::Error)]
pub enum WsError {
    #[error("invalid message: {reason}")]
    InvalidMessage { reason: String },

    #[error("unsupported message: {message}")]
    UnsupportedMessage { message: String },

    #[error("subscription not found: {subscription_id}")]
    SubscriptionNotFound { subscription_id: SubscriptionId },

    #[error("subscription failed: {reason}")]
    SubscriptionFailed { reason: String },

    #[error("invalid subscription parameters: {reason}")]
    InvalidSubscriptionParams { reason: String },

    #[error("downstream {target} error: {reason}")]
    Downstream { target: &'static str, reason: String },

    #[error("internal error: {reason}")]
    Internal { reason: String },
}

impl WsError {
    pub fn invalid_message(reason: impl Into<String>) -> Self {
        Self::InvalidMessage { reason: reason.into() }
    }

    pub fn unsupported_message(message: impl Into<String>) -> Self {
        Self::UnsupportedMessage { message: message.into() }
    }

    pub fn subscription_failed(reason: impl Into<String>) -> Self {
        Self::SubscriptionFailed { reason: reason.into() }
    }

    pub fn invalid_subscription_params(reason: impl Into<String>) -> Self {
        Self::InvalidSubscriptionParams { reason: reason.into() }
    }

    pub fn downstream(target: &'static str, reason: impl Into<String>) -> Self {
        Self::Downstream { target, reason: reason.into() }
    }

    pub fn internal(reason: impl Into<String>) -> Self {
        Self::Internal { reason: reason.into() }
    }

    pub fn user_message(&self) -> Cow<'_, str> {
        match self {
            Self::InvalidMessage { reason } => Cow::Owned(format!("invalid message: {reason}")),
            Self::UnsupportedMessage { message } => Cow::Owned(message.clone()),
            Self::SubscriptionNotFound { subscription_id } => {
                Cow::Owned(format!("subscription {} not found", subscription_id))
            }
            Self::SubscriptionFailed { reason } => {
                Cow::Owned(format!("subscription failed: {reason}"))
            }
            Self::InvalidSubscriptionParams { reason } => Cow::Owned(reason.clone()),
            Self::Downstream { target, reason } => {
                Cow::Owned(format!("{target} temporarily unavailable: {reason}"))
            }
            Self::Internal { reason } => Cow::Owned(format!("internal server error: {reason}")),
        }
    }

    pub fn to_ws_out(&self) -> WsOut {
        WsOut::Error { message: self.user_message().into_owned() }
    }
}

impl From<anyhow::Error> for WsError {
    fn from(error: anyhow::Error) -> Self {
        Self::internal(error.to_string())
    }
}

impl From<serde_json::Error> for WsError {
    fn from(error: serde_json::Error) -> Self {
        Self::invalid_message(error.to_string())
    }
}
