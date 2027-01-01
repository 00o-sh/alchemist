//! The trash: originals that wait before they are deleted.

use super::{AppState, api_error_response, save_config_or_response};
use crate::db::trash::ORIGINAL;
use crate::error::AlchemistError;
use crate::media::trash;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use std::sync::Arc;

pub(crate) async fn list_trash_handler(State(state): State<Arc<AppState>>) -> Response {
    match state.db.list_trash().await {
        Ok(items) => axum::Json(items).into_response(),
        Err(err) => failed(&err),
    }
}

/// Puts a file back. A restored original is put on the exclude list, or the
/// next look at the library would convert it again.
pub(crate) async fn restore_trash_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> Response {
    let item = match state.db.get_trash_item(id).await {
        Ok(Some(item)) => item,
        Ok(None) => return failed(&AlchemistError::Database(sqlx::Error::RowNotFound)),
        Err(err) => return failed(&err),
    };
    if item.kind == ORIGINAL {
        let _config_guard = state.config_update_lock.lock().await;
        let mut next_config = state.config.read().await.clone();
        if !next_config
            .scanner
            .exclude_paths
            .contains(&item.original_path)
        {
            next_config
                .scanner
                .exclude_paths
                .push(item.original_path.clone());
            if let Err(response) = save_config_or_response(&state, &next_config).await {
                return *response;
            }
            *state.config.write().await = next_config;
        }
    }
    // The file that gives way carries the details of the original.
    let integrations = state.config.read().await.integrations.clone();
    let details = match state.db.get_job_by_id(item.job_id).await {
        Ok(Some(job)) => {
            let path = std::path::PathBuf::from(job.output_path);
            crate::integrations::file_details(&integrations, &path).await
        }
        _ => None,
    };
    match trash::restore(&state.db, id, chrono::Utc::now().timestamp()).await {
        Ok(restored) => {
            let path = restored.path.clone();
            tokio::spawn(async move {
                crate::integrations::after_replacement(&integrations, &path, details).await;
            });
            axum::Json(serde_json::json!({
                "path": restored.path,
                "replaced": restored.replaced,
            }))
            .into_response()
        }
        Err(err) => failed(&err),
    }
}

pub(crate) async fn delete_trash_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> Response {
    match trash::delete(&state.db, id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => failed(&err),
    }
}

fn failed(err: &AlchemistError) -> Response {
    match err {
        AlchemistError::Database(sqlx::Error::RowNotFound) => api_error_response(
            StatusCode::NOT_FOUND,
            "TRASH_NOT_FOUND",
            "This file is not in the trash any more",
        ),
        AlchemistError::Io(problem) => {
            api_error_response(StatusCode::CONFLICT, "TRASH_FAILED", problem.to_string())
        }
        err => {
            tracing::error!("Trash: {err}");
            api_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "TRASH_FAILED",
                err.to_string(),
            )
        }
    }
}
