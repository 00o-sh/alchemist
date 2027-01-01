//! What Radarr and Sonarr have for the converted files, and setting it right.

use super::{AppState, api_error_response, config_read_error_response};
use crate::db::ConvertedFile;
use crate::integrations::{KnownFile, by_title};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// One renaming at a time.
static RENAMING: AtomicBool = AtomicBool::new(false);

struct RenamingGuard;

impl Drop for RenamingGuard {
    fn drop(&mut self) {
        RENAMING.store(false, Ordering::SeqCst);
    }
}

/// While the original is there, the conversion is still being checked, or the
/// original was kept. Radarr and Sonarr then go by the original.
fn original_is_there(file: &ConvertedFile) -> bool {
    file.input_path != file.output_path && Path::new(&file.input_path).exists()
}

#[derive(Deserialize)]
pub(crate) struct ListQuery {
    search: Option<String>,
    page: Option<usize>,
    limit: Option<usize>,
}

pub(crate) async fn list_arr_files_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<ListQuery>,
) -> Response {
    let mut files = match state.db.converted_files().await {
        Ok(files) => files,
        Err(err) => return config_read_error_response("list the converted files", &err),
    };
    if let Some(search) = query.search.as_deref().map(str::to_lowercase) {
        files.retain(|file| file.output_path.to_lowercase().contains(&search));
    }
    let total = files.len();
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let page = query.page.unwrap_or(1).max(1);
    let files: Vec<ConvertedFile> = files
        .into_iter()
        .skip((page - 1).saturating_mul(limit))
        .take(limit)
        .collect();

    let integrations = state.config.read().await.integrations.clone();
    let paths: Vec<PathBuf> = files
        .iter()
        .map(|file| PathBuf::from(&file.output_path))
        .collect();
    let mut known: HashMap<PathBuf, KnownFile> = HashMap::new();
    for group in by_title(&integrations, &paths).await {
        known.extend(group.known(&integrations).await);
    }
    let files: Vec<serde_json::Value> = files
        .iter()
        .zip(&paths)
        .map(|(file, path)| {
            let known = known.get(path);
            serde_json::json!({
                "job_id": file.id,
                "file": file.output_path,
                "original": Path::new(&file.input_path)
                    .file_name()
                    .map(|name| name.to_string_lossy()),
                "original_is_there": original_is_there(file),
                "app": known.map(|known| known.app),
                "quality": known.and_then(|known| known.quality.as_deref()),
                "new_name": known.and_then(|known| known.new_name.as_deref()),
            })
        })
        .collect();
    axum::Json(serde_json::json!({
        "total": total,
        "page": page,
        "renaming": RENAMING.load(Ordering::SeqCst),
        "files": files,
    }))
    .into_response()
}

#[derive(Deserialize)]
pub(crate) struct RenameRequest {
    /// Every converted file when left out.
    job_ids: Option<HashSet<i64>>,
}

/// Has Radarr and Sonarr rename converted files after their naming schemes, in
/// the background. Files whose original is still there are left out.
pub(crate) async fn rename_arr_files_handler(
    State(state): State<Arc<AppState>>,
    axum::Json(request): axum::Json<RenameRequest>,
) -> Response {
    let integrations = state.config.read().await.integrations.clone();
    if integrations.radarr.is_none() && integrations.sonarr.is_none() {
        return not_connected();
    }
    let files = match state.db.converted_files().await {
        Ok(files) => files,
        Err(err) => return config_read_error_response("list the converted files", &err),
    };
    if RENAMING.swap(true, Ordering::SeqCst) {
        return api_error_response(
            StatusCode::CONFLICT,
            "ARR_RENAME_RUNNING",
            "Files are being renamed already",
        );
    }
    let guard = RenamingGuard;
    let jobs: HashMap<PathBuf, i64> = files
        .into_iter()
        .filter(|file| {
            request
                .job_ids
                .as_ref()
                .is_none_or(|ids| ids.contains(&file.id))
        })
        .filter(|file| !original_is_there(file))
        .map(|file| (PathBuf::from(file.output_path), file.id))
        .collect();
    let count = jobs.len();
    let db = state.db.clone();
    tokio::spawn(async move {
        let _guard = guard;
        let paths: Vec<PathBuf> = jobs.keys().cloned().collect();
        let mut done = 0;
        for group in by_title(&integrations, &paths).await {
            for (file, renamed) in group.rename(&integrations).await {
                done += 1;
                if let Some(job_id) = jobs.get(&file)
                    && let Err(err) = db.set_job_output_path(*job_id, &renamed).await
                {
                    tracing::warn!(job_id, "Failed to note the new file name: {err}");
                }
            }
        }
        tracing::info!("Radarr/Sonarr renamed {done} of {count} converted files");
    });
    (
        StatusCode::ACCEPTED,
        axum::Json(serde_json::json!({ "looking_at": count })),
    )
        .into_response()
}

#[derive(Deserialize)]
pub(crate) struct QualityRequest {
    job_ids: HashSet<i64>,
    quality: String,
}

/// Sets the quality that Radarr or Sonarr has for converted files.
pub(crate) async fn set_arr_quality_handler(
    State(state): State<Arc<AppState>>,
    axum::Json(request): axum::Json<QualityRequest>,
) -> Response {
    let integrations = state.config.read().await.integrations.clone();
    if integrations.radarr.is_none() && integrations.sonarr.is_none() {
        return not_connected();
    }
    let files = match state.db.converted_files().await {
        Ok(files) => files,
        Err(err) => return config_read_error_response("list the converted files", &err),
    };
    let paths: Vec<PathBuf> = files
        .into_iter()
        .filter(|file| request.job_ids.contains(&file.id) && !original_is_there(file))
        .map(|file| PathBuf::from(file.output_path))
        .collect();
    let mut changed = 0;
    for group in by_title(&integrations, &paths).await {
        match group.set_quality(&integrations, &request.quality).await {
            Ok(count) => changed += count,
            Err(err) => {
                return api_error_response(
                    StatusCode::BAD_REQUEST,
                    "ARR_QUALITY_FAILED",
                    format!("{err}. Files changed before that: {changed}"),
                );
            }
        }
    }
    axum::Json(serde_json::json!({ "changed": changed })).into_response()
}

fn not_connected() -> Response {
    api_error_response(
        StatusCode::BAD_REQUEST,
        "ARR_NOT_CONFIGURED",
        "Neither Radarr nor Sonarr is set up under [integrations]",
    )
}
