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

    /// Where the files are, and the name of the title id in requests.
    fn files_endpoint(self) -> (&'static str, &'static str) {
        match self {
            Self::Radarr => ("moviefile", "movieId"),
            Self::Sonarr => ("episodefile", "seriesId"),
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

/// Follows a redirect only to the same host: the API key goes along.
pub(crate) fn same_host_redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        let from = attempt.previous().last().and_then(|url| url.host_str());
        if attempt.previous().len() > 5 {
            attempt.error("too many redirects")
        } else if from == attempt.url().host_str() {
            attempt.follow()
        } else {
            attempt.error("it redirects to another host")
        }
    })
}

fn client() -> Option<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(same_host_redirects())
        .timeout(REQUEST_TIMEOUT)
        .build()
        .ok()
}

/// Maps a path as Radarr/Sonarr report it to the path Alchemist sees.
fn to_local(connection: &ArrConnection, remote: &str) -> PathBuf {
    if let (Some(remote_root), Some(local_root)) = (&connection.remote_root, &connection.local_root)
    {
        let remote_root = remote_root.trim_end_matches('/');
        // "/tv" must not match "/tv-4k".
        if let Some(rest) = remote
            .strip_prefix(remote_root)
            .filter(|rest| rest.is_empty() || rest.starts_with('/'))
        {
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

/// Files that belong to one film or series.
pub struct TitleFiles {
    kind: ArrKind,
    title: CachedTitle,
    pub files: Vec<PathBuf>,
}

/// Sorts `files` by the Radarr or Sonarr title whose folder they are in, trying
/// Radarr first. Files of neither are left out.
pub async fn by_title(integrations: &IntegrationsConfig, files: &[PathBuf]) -> Vec<TitleFiles> {
    let mut groups: Vec<TitleFiles> = Vec::new();
    let mut left: Vec<&PathBuf> = files.iter().collect();
    for kind in [ArrKind::Radarr, ArrKind::Sonarr] {
        let Some(connection) = kind.connection(integrations) else {
            continue;
        };
        let Some(titles) = titles(kind, connection).await else {
            continue;
        };
        let first = groups.len();
        left.retain(|file| {
            // The longest matching folder wins, in case folders nest.
            let Some(title) = titles
                .iter()
                .filter(|title| file.starts_with(&title.local_path))
                .max_by_key(|title| title.local_path.as_os_str().len())
            else {
                return true;
            };
            match groups[first..]
                .iter_mut()
                .find(|group| group.title.id == title.id)
            {
                Some(group) => group.files.push(file.to_path_buf()),
                None => groups.push(TitleFiles {
                    kind,
                    title: title.clone(),
                    files: vec![file.to_path_buf()],
                }),
            }
            false
        });
    }
    groups
}

async fn title_for(
    integrations: &IntegrationsConfig,
    file: &Path,
) -> Option<(ArrKind, CachedTitle)> {
    let group = by_title(integrations, &[file.to_path_buf()]).await.pop()?;
    Some((group.kind, group.title))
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
    let (endpoint, title_key) = kind.files_endpoint();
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
    change_files(kind, connection, &[details.into()]).await
}

/// Sets details of files. Each entry has the `id` of a file and what to change.
async fn change_files(
    kind: ArrKind,
    connection: &ArrConnection,
    changes: &[serde_json::Value],
) -> Option<()> {
    let (endpoint, _) = kind.files_endpoint();
    ask(kind, connection, |client, base| {
        client.put(format!("{base}/{endpoint}/bulk")).json(changes)
    })
    .await?;
    Some(())
}

/// What Radarr or Sonarr has for a file.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct KnownFile {
    pub app: &'static str,
    pub quality: Option<String>,
    /// The name it would get, if that is not the one it has.
    pub new_name: Option<String>,
}

impl TitleFiles {
    /// The files that are not named after the naming scheme: file id and new
    /// path by current path.
    async fn new_names(
        &self,
        connection: &ArrConnection,
    ) -> Option<HashMap<PathBuf, (i64, PathBuf)>> {
        let (_, title_key) = self.kind.files_endpoint();
        let proposals = ask(self.kind, connection, |client, base| {
            client
                .get(format!("{base}/rename"))
                .query(&[(title_key, self.title.id)])
        })
        .await?;
        let file_key = match self.kind {
            ArrKind::Radarr => "movieFileId",
            ArrKind::Sonarr => "episodeFileId",
        };
        // Paths in it are relative to the folder of the title.
        let folder = &self.title.local_path;
        Some(
            proposals
                .as_array()?
                .iter()
                .filter_map(|proposal| {
                    Some((
                        folder.join(proposal["existingPath"].as_str()?),
                        (
                            proposal[file_key].as_i64()?,
                            folder.join(proposal["newPath"].as_str()?),
                        ),
                    ))
                })
                .collect(),
        )
    }

    /// What Radarr or Sonarr has for these files.
    pub async fn known(&self, integrations: &IntegrationsConfig) -> HashMap<PathBuf, KnownFile> {
        let Some(connection) = self.kind.connection(integrations) else {
            return HashMap::new();
        };
        let entries = files_of(self.kind, connection, &self.title)
            .await
            .unwrap_or_default();
        let new_names = self.new_names(connection).await.unwrap_or_default();
        self.files
            .iter()
            .filter_map(|file| {
                let entry = entries
                    .iter()
                    .find(|entry| is_file(connection, entry, file))?;
                let known = KnownFile {
                    app: match self.kind {
                        ArrKind::Radarr => "radarr",
                        ArrKind::Sonarr => "sonarr",
                    },
                    quality: entry["quality"]["quality"]["name"]
                        .as_str()
                        .map(str::to_string),
                    new_name: new_names
                        .get(file)
                        .and_then(|(_, path)| path.file_name())
                        .map(|name| name.to_string_lossy().into_owned()),
                };
                Some((file.clone(), known))
            })
            .collect()
    }

    /// Has these files renamed after the naming scheme. Other files of the
    /// title are left alone. Returns the old and new path of each renamed file.
    pub async fn rename(&self, integrations: &IntegrationsConfig) -> Vec<(PathBuf, PathBuf)> {
        let Some(connection) = self.kind.connection(integrations) else {
            return Vec::new();
        };
        let mut new_names = self.new_names(connection).await.unwrap_or_default();
        new_names.retain(|file, _| self.files.contains(file));
        if new_names.is_empty() {
            return Vec::new();
        }
        let (_, title_key) = self.kind.files_endpoint();
        let ids: Vec<i64> = new_names.values().map(|(id, _)| *id).collect();
        let rename = command(
            self.kind,
            connection,
            serde_json::json!({
                "name": "RenameFiles",
                title_key: self.title.id,
                "files": ids,
            }),
        )
        .await;
        if let Some(rename) = rename {
            finished(self.kind, connection, rename).await;
        }
        // The disk has the last word: a command can fail halfway.
        new_names
            .into_iter()
            .map(|(file, (_, renamed))| (file, renamed))
            .filter(|(file, renamed)| renamed.is_file() && (file == renamed || !file.exists()))
            .inspect(|(file, renamed)| {
                tracing::info!(
                    "{:?} renamed {} to {}",
                    self.kind,
                    file.display(),
                    renamed.display()
                );
            })
            .collect()
    }

    /// Sets the quality of these files, by its name in Radarr or Sonarr.
    /// Returns how many files it was set on.
    pub async fn set_quality(
        &self,
        integrations: &IntegrationsConfig,
        quality: &str,
    ) -> Result<usize, String> {
        let kind = self.kind;
        let no_answer = || format!("{kind:?} did not answer; see the log");
        let connection = kind.connection(integrations).ok_or_else(no_answer)?;
        let definitions = ask(kind, connection, |client, base| {
            client.get(format!("{base}/qualitydefinition"))
        })
        .await
        .ok_or_else(no_answer)?;
        let qualities: Vec<&serde_json::Value> = definitions
            .as_array()
            .into_iter()
            .flatten()
            .map(|definition| &definition["quality"])
            .collect();
        let wanted = qualities
            .iter()
            .find(|entry| entry["name"].as_str() == Some(quality))
            .ok_or_else(|| {
                let names: Vec<&str> = qualities
                    .iter()
                    .filter_map(|entry| entry["name"].as_str())
                    .collect();
                format!(
                    "{kind:?} has no quality named {quality}. It has: {}",
                    names.join(", ")
                )
            })?;
        let changes: Vec<serde_json::Value> = files_of(kind, connection, &self.title)
            .await
            .ok_or_else(no_answer)?
            .into_iter()
            .filter(|entry| {
                self.files
                    .iter()
                    .any(|file| is_file(connection, entry, file))
            })
            .map(|entry| {
                // Keeps the revision (Proper, Repack).
                let mut quality = entry["quality"].clone();
                quality["quality"] = (*wanted).clone();
                serde_json::json!({ "id": entry["id"], "quality": quality })
            })
            .collect();
        if !changes.is_empty() {
            change_files(kind, connection, &changes)
                .await
                .ok_or_else(no_answer)?;
        }
        Ok(changes.len())
    }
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
    let refresh = match kind {
        ArrKind::Radarr => serde_json::json!({ "name": "RefreshMovie", "movieIds": [title.id] }),
        ArrKind::Sonarr => serde_json::json!({ "name": "RefreshSeries", "seriesId": title.id }),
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

    let group = TitleFiles {
        kind,
        title,
        files: vec![file.to_path_buf()],
    };
    let (_, renamed) = group.rename(integrations).await.pop()?;
    Some(renamed)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use axum::extract::{Json, Query, State};
    use axum::routing::{get, post, put};
    use serde_json::{Value, json};
    use std::sync::{Arc, Mutex as StdMutex};

    pub(crate) type Asked = Arc<StdMutex<Vec<Value>>>;

    /// A Radarr with one film, and the commands it was given.
    pub(crate) async fn radarr(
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
                "/api/v3/qualitydefinition",
                get(|| std::future::ready(Json(json!([
                    {"quality": {"id": 31, "name": "Remux-2160p"}},
                ])))),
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
                tautulli: None,
            },
            asked,
        ))
    }

    pub(crate) fn film_folder() -> anyhow::Result<PathBuf> {
        let film = std::env::temp_dir().join(format!("alchemist_arr_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&film)?;
        std::fs::write(film.join("old HEVC.mkv"), "film")?;
        Ok(film)
    }

    #[test]
    fn a_remote_root_only_matches_whole_folders() {
        let connection = ArrConnection {
            url: "http://sonarr:8989".to_string(),
            api_key: "key".to_string(),
            remote_root: Some("/tv/".to_string()),
            local_root: Some("/media/shows".to_string()),
            rename_files: false,
        };
        let local = |remote: &str| to_local(&connection, remote);
        assert_eq!(local("/tv/Friends"), Path::new("/media/shows/Friends"));
        assert_eq!(local("/tv"), Path::new("/media/shows"));
        assert_eq!(local("/tv-4k/Friends"), Path::new("/tv-4k/Friends"));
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

    #[tokio::test]
    async fn a_quality_is_set_by_name() -> anyhow::Result<()> {
        let film = film_folder()?;
        let (integrations, asked) = radarr(film.clone(), false).await?;
        let groups = by_title(&integrations, &[film.join("old HEVC.mkv")]).await;
        assert_eq!(groups.len(), 1);
        assert_eq!(
            groups[0].set_quality(&integrations, "Remux-2160p").await,
            Ok(1)
        );
        assert_eq!(
            asked.lock().map(|asked| asked.clone()).unwrap_or_default(),
            [json!([{"id": 2, "quality": {"quality": {"id": 31, "name": "Remux-2160p"}}}])]
        );
        let unknown = groups[0].set_quality(&integrations, "Remux").await;
        assert!(unknown.is_err_and(|err| err.contains("It has: Remux-2160p")));
        std::fs::remove_dir_all(film)?;
        Ok(())
    }

    /// Episodes of one series are renamed together, and only those asked for.
    #[tokio::test]
    async fn sonarr_renames_episodes_of_a_series_at_once() -> anyhow::Result<()> {
        let show = std::env::temp_dir().join(format!("alchemist_arr_{}", rand::random::<u64>()));
        std::fs::create_dir_all(show.join("Season 01"))?;
        let episode = |name: &str| show.join("Season 01").join(name);
        for name in ["a HEVC.mkv", "b HEVC.mkv", "c HEVC.mkv"] {
            std::fs::write(episode(name), "episode")?;
        }
        let asked = Asked::default();
        let (folder, season) = (show.clone(), show.join("Season 01"));
        let files = season.clone();
        let app = axum::Router::new()
            .route(
                "/api/v3/series",
                get(move || std::future::ready(Json(json!([{"id": 3, "path": folder}])))),
            )
            .route(
                "/api/v3/episodefile",
                get(move || {
                    std::future::ready(Json(json!([
                        {"id": 11, "path": files.join("a HEVC.mkv"),
                         "quality": {"quality": {"name": "WEBDL-1080p"}}},
                    ])))
                }),
            )
            .route(
                "/api/v3/rename",
                get(|Query(query): Query<HashMap<String, String>>| {
                    assert_eq!(query.get("seriesId").map(String::as_str), Some("3"));
                    std::future::ready(Json(json!([
                        {"episodeFileId": 11, "existingPath": "Season 01/a HEVC.mkv", "newPath": "Season 01/a AV1.mkv"},
                        {"episodeFileId": 12, "existingPath": "Season 01/b HEVC.mkv", "newPath": "Season 01/b AV1.mkv"},
                        {"episodeFileId": 13, "existingPath": "Season 01/c HEVC.mkv", "newPath": "Season 01/c AV1.mkv"},
                    ])))
                }),
            )
            .route(
                "/api/v3/command",
                post(move |State(asked): State<Asked>, Json(command): Json<Value>| async move {
                    for name in ["a", "b"] {
                        let _ = std::fs::rename(
                            season.join(format!("{name} HEVC.mkv")),
                            season.join(format!("{name} AV1.mkv")),
                        );
                    }
                    if let Ok(mut asked) = asked.lock() {
                        asked.push(command);
                    }
                    Json(json!({"id": 5}))
                }),
            )
            .route(
                "/api/v3/command/5",
                get(|| std::future::ready(Json(json!({"status": "completed"})))),
            )
            .with_state(asked.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let integrations = IntegrationsConfig {
            radarr: None,
            sonarr: Some(ArrConnection {
                url: format!("http://{}", listener.local_addr()?),
                api_key: "key".to_string(),
                remote_root: None,
                local_root: None,
                rename_files: false,
            }),
            tautulli: None,
        };
        tokio::spawn(async move { axum::serve(listener, app).await });

        let wanted = [episode("a HEVC.mkv"), episode("b HEVC.mkv")];
        let groups = by_title(&integrations, &wanted).await;
        assert_eq!(groups.len(), 1);
        let known = groups[0].known(&integrations).await;
        assert_eq!(
            known.get(&wanted[0]),
            Some(&KnownFile {
                app: "sonarr",
                quality: Some("WEBDL-1080p".to_string()),
                new_name: Some("a AV1.mkv".to_string()),
            })
        );
        let mut renamed = groups[0].rename(&integrations).await;
        renamed.sort();
        assert_eq!(
            renamed,
            [
                (wanted[0].clone(), episode("a AV1.mkv")),
                (wanted[1].clone(), episode("b AV1.mkv")),
            ]
        );
        let asked = asked.lock().map(|asked| asked.clone()).unwrap_or_default();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0]["seriesId"], 3);
        let mut ids: Vec<i64> = asked[0]["files"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_i64)
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, [11, 12]);
        assert!(episode("c HEVC.mkv").exists());
        std::fs::remove_dir_all(show)?;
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

    #[tokio::test]
    async fn a_redirect_does_not_take_the_key_to_another_host()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use axum::{Router, response::Redirect, routing::get};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let elsewhere = format!("http://localhost:{port}/there");
        let app = Router::new()
            .route("/here", get(|| async { Redirect::temporary("/there") }))
            .route(
                "/away",
                get(move || async move { Redirect::temporary(&elsewhere) }),
            )
            .route("/there", get(|| async { "ok" }));
        tokio::spawn(async move { axum::serve(listener, app).await });
        let client = client().ok_or("no client")?;
        let url = |path: &str| format!("http://127.0.0.1:{port}/{path}");
        assert_eq!(client.get(url("here")).send().await?.text().await?, "ok");
        assert!(client.get(url("away")).send().await.is_err());
        Ok(())
    }
}
