use thiserror::Error;
use reqwest::StatusCode;

#[derive(Error, Debug)]
pub enum ArbError {
    #[error("HTTP error: {status} - {message}")]
    Http { status: u16, message: String },

    #[error("WebSocket error: {0}")]
    Ws(String),

    #[error("Config error: {0}")]
    Config(String),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Invalid data: {0}")]
    InvalidData(String),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Other: {0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, ArbError>;

impl From<reqwest::Error> for ArbError {
    fn from(e: reqwest::Error) -> Self {
        if e.is_status() {
            if let Some(status) = e.status() {
                return ArbError::Http {
                    status: status.as_u16(),
                    message: e.to_string(),
                };
            }
        }
        ArbError::Other(e.to_string())
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for ArbError {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        ArbError::Ws(e.to_string())
    }
}

impl From<tokio::time::error::Elapsed> for ArbError {
    fn from(_: tokio::time::error::Elapsed) -> Self {
        ArbError::Timeout("Operation timed out".to_string())
    }
}
