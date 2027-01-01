//! Radarr and Sonarr: learn a title's original language and a film's runtime,
//! and ask them to rescan a folder after Alchemist replaces a file in it.
//!
//! Every call here is best effort. A failure is logged and treated as "no
//! information": the planner then keeps every audio language, and a missed
//! rescan is caught by Radarr/Sonarr's own periodic refresh.

use crate::config::{ArrConnection, IntegrationsConfig};
use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// How long a fetched title list is reused before asking again.
const CACHE_TTL: Duration = Duration::from_secs(600);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ArrKind {
    Radarr,
    Sonarr,
}

impl ArrKind {
    fn list_endpoint(self) -> &'static str {
        match self {
            Self::Radarr => "api/v3/movie",
            Self::Sonarr => "api/v3/series",
        }
    }

    fn connection(self, integrations: &IntegrationsConfig) -> Option<&ArrConnection> {
        match self {
            Self::Radarr => integrations.radarr.as_ref(),
            Self::Sonarr => integrations.sonarr.as_ref(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct ArrTitle {
    id: i64,
    path: String,
    #[serde(rename = "originalLanguage")]
    original_language: Option<ArrLanguage>,
    /// Minutes; 0 when unknown.
    #[serde(default)]
    runtime: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
struct ArrLanguage {
    name: Option<String>,
}

#[derive(Debug, Clone)]
struct CachedTitle {
    id: i64,
    /// The title folder as Alchemist sees it.
    local_path: PathBuf,
    original_language: Option<String>,
    runtime_secs: Option<f64>,
}

struct CacheEntry {
    fetched: Instant,
    titles: Vec<CachedTitle>,
}

fn cache() -> &'static Mutex<HashMap<(ArrKind, String), CacheEntry>> {
    static CACHE: OnceLock<Mutex<HashMap<(ArrKind, String), CacheEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn client() -> Option<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .ok()
}

/// Maps a path as Radarr/Sonarr report it to the path Alchemist sees.
fn to_local(connection: &ArrConnection, remote: &str) -> PathBuf {
    if let (Some(remote_root), Some(local_root)) = (&connection.remote_root, &connection.local_root)
    {
        let remote_root = remote_root.trim_end_matches('/');
        if let Some(rest) = remote.strip_prefix(remote_root) {
            return PathBuf::from(format!("{}{}", local_root.trim_end_matches('/'), rest));
        }
    }
    PathBuf::from(remote)
}

async fn titles(kind: ArrKind, connection: &ArrConnection) -> Option<Vec<CachedTitle>> {
    {
        let cache = cache().lock().await;
        if let Some(entry) = cache.get(&(kind, connection.url.clone()))
            && entry.fetched.elapsed() < CACHE_TTL
        {
            return Some(entry.titles.clone());
        }
    }

    let url = format!(
        "{}/{}",
        connection.url.trim_end_matches('/'),
        kind.list_endpoint()
    );
    let response = client()?
        .get(&url)
        .header("X-Api-Key", &connection.api_key)
        .send()
        .await;
    let fetched: Vec<ArrTitle> = match response {
        Ok(response) if response.status().is_success() => match response.json().await {
            Ok(list) => list,
            Err(err) => {
                tracing::warn!("{kind:?}: could not read the title list: {err}");
                return None;
            }
        },
        Ok(response) => {
            tracing::warn!(
                "{kind:?}: title list request returned {}",
                response.status()
            );
            return None;
        }
        Err(err) => {
            tracing::warn!("{kind:?}: title list request failed: {err}");
            return None;
        }
    };

    let titles: Vec<CachedTitle> = fetched
        .into_iter()
        .map(|title| CachedTitle {
            id: title.id,
            local_path: to_local(connection, &title.path),
            original_language: title
                .original_language
                .and_then(|language| language.name)
                .filter(|name| !name.trim().is_empty() && !name.eq_ignore_ascii_case("unknown"))
                .map(|name| crate::media::planner::normalize_language(&name)),
            runtime_secs: title
                .runtime
                .filter(|minutes| *minutes > 0.0)
                .map(|minutes| minutes * 60.0),
        })
        .collect();

    cache().lock().await.insert(
        (kind, connection.url.clone()),
        CacheEntry {
            fetched: Instant::now(),
            titles: titles.clone(),
        },
    );
    Some(titles)
}

/// The Radarr/Sonarr title whose folder contains `file`, trying Radarr first.
async fn title_for(
    integrations: &IntegrationsConfig,
    file: &Path,
) -> Option<(ArrKind, CachedTitle)> {
    for (kind, connection) in [
        (ArrKind::Radarr, integrations.radarr.as_ref()),
        (ArrKind::Sonarr, integrations.sonarr.as_ref()),
    ] {
        let Some(connection) = connection else {
            continue;
        };
        let Some(titles) = titles(kind, connection).await else {
            continue;
        };
        // The longest matching folder wins, in case folders nest.
        if let Some(title) = titles
            .into_iter()
            .filter(|title| file.starts_with(&title.local_path))
            .max_by_key(|title| title.local_path.as_os_str().len())
        {
            return Some((kind, title));
        }
    }
    None
}

/// ISO 639-2 code of the original language of the title `file` belongs to,
/// when Radarr or Sonarr knows it.
pub async fn original_language_for(
    integrations: &IntegrationsConfig,
    file: &Path,
) -> Option<String> {
    if integrations.radarr.is_none() && integrations.sonarr.is_none() {
        return None;
    }
    title_for(integrations, file)
        .await
        .and_then(|(_, title)| title.original_language)
}

/// Runtime of the film `file` belongs to, when Radarr knows it. Sonarr is left
/// out: it has one runtime for all episodes of a series.
pub async fn film_runtime_secs(integrations: &IntegrationsConfig, file: &Path) -> Option<f64> {
    integrations.radarr.as_ref()?;
    title_for(integrations, file)
        .await
        .filter(|(kind, _)| *kind == ArrKind::Radarr)
        .and_then(|(_, title)| title.runtime_secs)
}

/// Sends a request to Radarr or Sonarr and reads the JSON of the answer.
async fn ask(
    kind: ArrKind,
    connection: &ArrConnection,
    request: impl FnOnce(&reqwest::Client, &str) -> reqwest::RequestBuilder,
) -> Option<serde_json::Value> {
    let base = format!("{}/api/v3", connection.url.trim_end_matches('/'));
    let response = request(&client()?, &base)
        .header("X-Api-Key", &connection.api_key)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);
    match response {
        Ok(response) => match response.json().await {
            Ok(answer) => Some(answer),
            Err(err) => {
                tracing::warn!("{kind:?}: could not read an answer: {err}");
                None
            }
        },
        Err(err) => {
            tracing::warn!("{kind:?}: a request failed: {err}");
            None
        }
    }
}

/// Queues a command and returns its id.
async fn command(
    kind: ArrKind,
    connection: &ArrConnection,
    body: serde_json::Value,
) -> Option<i64> {
    ask(kind, connection, |client, base| {
        client.post(format!("{base}/command")).json(&body)
    })
    .await?
    .get("id")?
    .as_i64()
}

/// Waits until a queued command is done. False when it failed or takes too long.
async fn finished(kind: ArrKind, connection: &ArrConnection, command: i64) -> bool {
    const POLL: Duration = Duration::from_secs(if cfg!(test) { 0 } else { 3 });
    const LIMIT: Duration = Duration::from_secs(15 * 60);
    let started = Instant::now();
    while started.elapsed() < LIMIT {
        let status = ask(kind, connection, |client, base| {
            client.get(format!("{base}/command/{command}"))
        })
        .await;
        match status.as_ref().and_then(|status| status["status"].as_str()) {
            Some("completed") => return true,
            Some("queued" | "started") => tokio::time::sleep(POLL).await,
            other => {
                tracing::warn!("{kind:?}: command {command} ended as {other:?}");
                return false;
            }
        }
    }
    tracing::warn!("{kind:?}: command {command} is not done yet; not waiting any longer");
    false
}

/// The files Radarr or Sonarr has for a title.
async fn files_of(
    kind: ArrKind,
    connection: &ArrConnection,
    title: &CachedTitle,
) -> Option<Vec<serde_json::Value>> {
    let (endpoint, title_key) = match kind {
        ArrKind::Radarr => ("moviefile", "movieId"),
        ArrKind::Sonarr => ("episodefile", "seriesId"),
    };
    let files = ask(kind, connection, |client, base| {
        client
            .get(format!("{base}/{endpoint}"))
            .query(&[(title_key, title.id)])
    })
    .await?;
    files.as_array().cloned()
}

/// Whether `entry` of [`files_of`] is `file`.
fn is_file(connection: &ArrConnection, entry: &serde_json::Value, file: &Path) -> bool {
    entry["path"]
        .as_str()
        .is_some_and(|path| to_local(connection, path) == file)
}

/// What Radarr or Sonarr knows about a file and cannot read from a conversion
/// of it: where it came from ("Remux-2160p") and the edition. To be asked while
/// the file is still there, and given to [`after_replacement`].
pub async fn file_details(
    integrations: &IntegrationsConfig,
    file: &Path,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    let (kind, title) = title_for(integrations, file).await?;
    let connection = kind.connection(integrations)?;
    let entry = files_of(kind, connection, &title)
        .await?
        .into_iter()
        .find(|entry| is_file(connection, entry, file))?;
    Some(
        ["quality", "edition"]
            .into_iter()
            .filter_map(|key| Some((key.to_string(), entry.get(key)?.clone())))
            .filter(|(_, value)| !value.is_null())
            .collect(),
    )
}

/// Gives `file` the details of the original it was made from. Without this,
/// the quality is guessed from the name, and a guess below the real one can
/// make Radarr or Sonarr download the title again as an upgrade.
async fn keep_details(
    kind: ArrKind,
    connection: &ArrConnection,
    title: &CachedTitle,
    file: &Path,
    mut details: serde_json::Map<String, serde_json::Value>,
) -> Option<()> {
    let id = files_of(kind, connection, title)
        .await?
        .iter()
        .find(|entry| is_file(connection, entry, file))?["id"]
        .as_i64()?;
    details.insert("id".to_string(), id.into());
    let endpoint = match kind {
        ArrKind::Radarr => "moviefile",
        ArrKind::Sonarr => "episodefile",
    };
    ask(kind, connection, |client, base| {
        client
            .put(format!("{base}/{endpoint}/bulk"))
            .json(&[details])
    })
    .await?;
    Some(())
}

/// Tells Radarr or Sonarr that `file` took the place of a title's file, and has
/// it renamed after the naming scheme there if `rename_files` is on. Returns
/// the new path when the file was renamed.
///
/// `original` is what [`file_details`] said about the replaced file.
///
/// To be called once the original is gone: while it is still there, it stays
/// the title's file, and is then reported as missing.
pub async fn after_replacement(
    integrations: &IntegrationsConfig,
    file: &Path,
    original: Option<serde_json::Map<String, serde_json::Value>>,
) -> Option<PathBuf> {
    let (kind, title) = title_for(integrations, file).await?;
    let connection = kind.connection(integrations)?;
    let (refresh, title_key, file_key) = match kind {
        ArrKind::Radarr => (
            serde_json::json!({ "name": "RefreshMovie", "movieIds": [title.id] }),
            "movieId",
            "movieFileId",
        ),
        ArrKind::Sonarr => (
            serde_json::json!({ "name": "RefreshSeries", "seriesId": title.id }),
            "seriesId",
            "episodeFileId",
        ),
    };
    let refresh = command(kind, connection, refresh).await?;
    tracing::info!("Asked {kind:?} to rescan {}", file.display());
    let original = original.filter(|details| !details.is_empty());
    if (original.is_none() && !connection.rename_files)
        || !finished(kind, connection, refresh).await
    {
        return None;
    }
    if let Some(details) = original
        && keep_details(kind, connection, &title, file, details)
            .await
            .is_none()
    {
        // A new name would carry the wrong quality for good.
        tracing::warn!("{kind:?}: could not keep the quality of {}", file.display());
        return None;
    }
    if !connection.rename_files {
        return None;
    }

    let proposals = ask(kind, connection, |client, base| {
        client
            .get(format!("{base}/rename"))
            .query(&[(title_key, title.id)])
    })
    .await?;
    // Paths in it are relative to the folder of the title. Other files of the
    // title are not ours to rename.
    let proposal = proposals.as_array()?.iter().find(|proposal| {
        proposal["existingPath"]
            .as_str()
            .is_some_and(|path| title.local_path.join(path) == file)
    })?;
    let renamed = title.local_path.join(proposal["newPath"].as_str()?);
    let rename = command(
        kind,
        connection,
        serde_json::json!({
            "name": "RenameFiles",
            title_key: title.id,
            "files": [proposal[file_key].as_i64()?],
        }),
    )
    .await?;
    if !finished(kind, connection, rename).await || !renamed.is_file() {
        return None;
    }
    tracing::info!(
        "{kind:?} renamed {} to {}",
        file.display(),
        renamed.display()
    );
    Some(renamed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Json, Query, State};
    use axum::routing::{get, post, put};
    use serde_json::{Value, json};
    use std::sync::{Arc, Mutex as StdMutex};

    type Asked = Arc<StdMutex<Vec<Value>>>;

    /// A Radarr with one film, and the commands it was given.
    async fn radarr(
        film: PathBuf,
        rename_files: bool,
    ) -> anyhow::Result<(IntegrationsConfig, Asked)> {
        let asked = Asked::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let folder = film.clone();
        let files = film.clone();
        let app = axum::Router::new()
            .route(
                "/api/v3/movie",
                get(move || std::future::ready(Json(json!([{"id": 7, "path": folder}])))),
            )
            .route(
                "/api/v3/command",
                post(move |State(asked): State<Asked>, Json(command): Json<Value>| async move {
                    if command["name"] == "RenameFiles" {
                        let _ = std::fs::rename(film.join("old HEVC.mkv"), film.join("new AV1.mkv"));
                    }
                    if let Ok(mut asked) = asked.lock() {
                        asked.push(command);
                    }
                    Json(json!({"id": 5, "status": "queued"}))
                }),
            )
            .route(
                "/api/v3/moviefile",
                get(move |Query(query): Query<HashMap<String, String>>| {
                    assert_eq!(query.get("movieId").map(String::as_str), Some("7"));
                    std::future::ready(Json(json!([
                        {"id": 1, "path": files.join("original.mkv"), "edition": "IMAX",
                         "quality": {"quality": {"name": "Remux-2160p"}}, "releaseGroup": "GRP"},
                        {"id": 2, "path": files.join("old HEVC.mkv"),
                         "quality": {"quality": {"name": "WEBDL-2160p"}}},
                    ])))
                }),
            )
            .route(
                "/api/v3/moviefile/bulk",
                put(|State(asked): State<Asked>, Json(files): Json<Value>| async move {
                    if let Ok(mut asked) = asked.lock() {
                        asked.push(files);
                    }
                    Json(json!([]))
                }),
            )
            .route(
                "/api/v3/command/5",
                get(|| std::future::ready(Json(json!({"id": 5, "status": "completed"})))),
            )
            .route(
                "/api/v3/rename",
                get(|Query(query): Query<HashMap<String, String>>| {
                    assert_eq!(query.get("movieId").map(String::as_str), Some("7"));
                    std::future::ready(Json(json!([
                        {"movieFileId": 1, "existingPath": "other.mkv", "newPath": "x.mkv"},
                        {"movieFileId": 2, "existingPath": "old HEVC.mkv", "newPath": "new AV1.mkv"},
                    ])))
                }),
            )
            .with_state(asked.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let radarr = ArrConnection {
            url,
            api_key: "key".to_string(),
            remote_root: None,
            local_root: None,
            rename_files,
        };
        Ok((
            IntegrationsConfig {
                radarr: Some(radarr),
                sonarr: None,
            },
            asked,
        ))
    }

    fn film_folder() -> anyhow::Result<PathBuf> {
        let film = std::env::temp_dir().join(format!("alchemist_arr_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&film)?;
        std::fs::write(film.join("old HEVC.mkv"), "film")?;
        Ok(film)
    }

    #[tokio::test]
    async fn radarr_renames_only_the_converted_file() -> anyhow::Result<()> {
        let film = film_folder()?;
        let (integrations, asked) = radarr(film.clone(), true).await?;
        assert_eq!(
            after_replacement(&integrations, &film.join("old HEVC.mkv"), None).await,
            Some(film.join("new AV1.mkv"))
        );
        let asked = asked.lock().map(|asked| asked.clone()).unwrap_or_default();
        assert_eq!(
            asked,
            [
                json!({"name": "RefreshMovie", "movieIds": [7]}),
                json!({"name": "RenameFiles", "movieId": 7, "files": [2]}),
            ]
        );
        std::fs::remove_dir_all(film)?;
        Ok(())
    }

    #[tokio::test]
    async fn radarr_only_rescans_unless_told_to_rename() -> anyhow::Result<()> {
        let film = film_folder()?;
        let (integrations, asked) = radarr(film.clone(), false).await?;
        assert_eq!(
            after_replacement(&integrations, &film.join("old HEVC.mkv"), None).await,
            None
        );
        assert_eq!(asked.lock().map(|asked| asked.len()).unwrap_or(0), 1);
        assert!(film.join("old HEVC.mkv").exists());
        std::fs::remove_dir_all(film)?;
        Ok(())
    }

    #[tokio::test]
    async fn the_quality_of_the_original_is_kept() -> anyhow::Result<()> {
        let film = film_folder()?;
        let (integrations, asked) = radarr(film.clone(), true).await?;
        let original = file_details(&integrations, &film.join("original.mkv")).await;
        after_replacement(&integrations, &film.join("old HEVC.mkv"), original).await;
        let asked = asked.lock().map(|asked| asked.clone()).unwrap_or_default();
        assert_eq!(
            asked.get(1),
            Some(&json!([{
                "id": 2,
                "quality": {"quality": {"name": "Remux-2160p"}},
                "edition": "IMAX",
            }]))
        );
        assert_eq!(
            asked.get(2).map(|command| &command["name"]),
            Some(&json!("RenameFiles"))
        );
        std::fs::remove_dir_all(film)?;
        Ok(())
    }

    #[test]
    fn remote_paths_map_to_local_roots() {
        let connection = ArrConnection {
            url: "http://radarr:7878".to_string(),
            api_key: "key".to_string(),
            remote_root: Some("/movies/".to_string()),
            local_root: Some("/media/movies".to_string()),
            rename_files: false,
        };
        assert_eq!(
            to_local(&connection, "/movies/Toy Story (1995)"),
            PathBuf::from("/media/movies/Toy Story (1995)")
        );
        assert_eq!(
            to_local(&connection, "/elsewhere/Film"),
            PathBuf::from("/elsewhere/Film")
        );
    }
}
