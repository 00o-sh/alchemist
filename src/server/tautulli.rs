//! Watch history and playback from Tautulli.

use super::{AppState, api_error_response};
use crate::config::TautulliConnection;
use crate::tautulli;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Deserialize)]
pub(crate) struct HistoryQuery {
    days: Option<u32>,
    search: Option<String>,
    limit: Option<usize>,
}

async fn connection(state: &AppState) -> Option<TautulliConnection> {
    state.config.read().await.integrations.tautulli.clone()
}

fn days(asked: Option<u32>) -> u32 {
    asked.unwrap_or(30).clamp(1, 3650)
}

fn failed(err: String) -> Response {
    api_error_response(StatusCode::BAD_GATEWAY, "TAUTULLI_FAILED", err)
}

pub(crate) async fn history_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HistoryQuery>,
) -> Response {
    let Some(connection) = connection(&state).await else {
        return api_error_response(
            StatusCode::BAD_REQUEST,
            "TAUTULLI_NOT_CONFIGURED",
            "Tautulli is not set up under [integrations.tautulli]",
        );
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 500);
    match tautulli::history(
        &connection,
        days(query.days),
        query.search.as_deref(),
        limit,
    )
    .await
    {
        Ok((total, plays)) => {
            axum::Json(serde_json::json!({ "total": total, "plays": plays })).into_response()
        }
        Err(err) => failed(err),
    }
}

/// Answers `connected: false` without Tautulli, so that the Intelligence page
/// can leave the section out.
pub(crate) async fn playback_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HistoryQuery>,
) -> Response {
    let Some(connection) = connection(&state).await else {
        return axum::Json(serde_json::json!({ "connected": false })).into_response();
    };
    let days = days(query.days);
    match tautulli::playback(&connection, days).await {
        Ok(playback) => axum::Json(serde_json::json!({
            "connected": true,
            "days": days,
            "plays": playback.plays,
            "devices": playback.devices,
            "transcodes": playback.transcodes,
        }))
        .into_response(),
        Err(err) => failed(err),
    }
}
