//! Error responses with the Spring `ApiExceptionHandler` body `{"error","message"}`. Messages never carry
//! request content: Fluent Bit writes response bodies into its own log.

use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

#[derive(Debug)]
pub struct Rejected {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
    pub retry_after: Option<&'static str>,
}

impl Rejected {
    pub fn bad_request(code: &'static str, message: String) -> Rejected {
        Rejected { status: 400, code, message, retry_after: None }
    }
    pub fn too_large(code: &'static str, message: String) -> Rejected {
        Rejected { status: 413, code, message, retry_after: None }
    }
    pub fn unsupported(code: &'static str, message: String) -> Rejected {
        Rejected { status: 415, code, message, retry_after: None }
    }
    /// Admission limit: rejected before Kafka, so a resend cannot duplicate.
    pub fn busy(message: String) -> Rejected {
        Rejected { status: 503, code: "INGEST_BUSY", message, retry_after: Some("2") }
    }
    /// Not every record was acknowledged; some may already be in Kafka (FINAL removes the duplicates).
    pub fn kafka(message: String) -> Rejected {
        Rejected { status: 503, code: "KAFKA_UNAVAILABLE", message, retry_after: Some("5") }
    }
}

#[derive(Serialize)]
struct ApiError<'a> {
    error: &'a str,
    message: &'a str,
}

impl IntoResponse for Rejected {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut response = (status, Json(ApiError { error: self.code, message: &self.message })).into_response();
        if let Some(v) = self.retry_after {
            response.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static(v));
        }
        response
    }
}
