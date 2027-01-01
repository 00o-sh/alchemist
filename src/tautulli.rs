//! Tautulli: what was watched on Plex, and whether the player took a file as it
//! is or Plex had to convert it. That tells whether AV1 works for the people
//! and devices in this house.

use crate::config::TautulliConnection;
use crate::db::Watched;
use futures::StreamExt;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::Mutex;

/// Plays looked at for the playback summary. Each needs a request of its own.
const MAX_PLAYS: usize = 300;
/// Stream details kept in memory. A finished play never changes.
const MAX_CACHED: usize = 5_000;

/// Numbers arrive as numbers or as text, depending on the field and version.
fn number<'de, D: serde::Deserializer<'de>>(value: D) -> Result<i64, D::Error> {
    let value = <serde_json::Value as serde::Deserialize>::deserialize(value)?;
    Ok(value
        .as_i64()
        .or_else(|| value.as_str()?.parse().ok())
        .unwrap_or(0))
}

/// Missing text arrives as null.
fn text<'de, D: serde::Deserializer<'de>>(value: D) -> Result<String, D::Error> {
    Ok(<Option<String> as serde::Deserialize>::deserialize(value)?.unwrap_or_default())
}

/// One play on Plex.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct Play {
    #[serde(default, deserialize_with = "number")]
    pub row_id: i64,
    /// Unix seconds.
    #[serde(default, deserialize_with = "number")]
    pub started: i64,
    #[serde(default, deserialize_with = "text", rename(deserialize = "full_title"))]
    pub title: String,
    #[serde(
        default,
        deserialize_with = "text",
        rename(deserialize = "friendly_name")
    )]
    pub user: String,
    #[serde(default, deserialize_with = "text")]
    pub player: String,
    #[serde(default, deserialize_with = "text")]
    pub platform: String,
    #[serde(default, deserialize_with = "text")]
    pub media_type: String,
    #[serde(default, deserialize_with = "number")]
    pub percent_complete: i64,
    /// "direct play", "copy" or "transcode", for picture and sound together.
    #[serde(default, deserialize_with = "text")]
    pub transcode_decision: String,
}

#[derive(Debug, serde::Deserialize)]
struct History {
    #[serde(default, rename = "recordsFiltered", deserialize_with = "number")]
    total: i64,
    #[serde(default)]
    data: Vec<Play>,
}

/// How the picture of a play was sent.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
struct Stream {
    #[serde(default, deserialize_with = "text")]
    video_codec: String,
    #[serde(default, deserialize_with = "text")]
    stream_video_decision: String,
    #[serde(default, deserialize_with = "text")]
    quality_profile: String,
}

impl Stream {
    fn is_transcoded(&self) -> bool {
        self.stream_video_decision.eq_ignore_ascii_case("transcode")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Device {
    pub player: String,
    pub platform: String,
    /// AV1 plays where the picture was sent as it is.
    pub direct: usize,
    /// AV1 plays where Plex converted the picture.
    pub transcoded: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Transcode {
    pub title: String,
    pub player: String,
    pub started: i64,
    /// The quality the player asked for. Anything but "Original" means that the
    /// player wanted less, which has nothing to do with AV1.
    pub quality_profile: String,
}

/// How AV1 files played.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Playback {
    /// Plays looked at, whatever their codec.
    pub plays: usize,
    /// Most AV1 plays first.
    pub devices: Vec<Device>,
    /// AV1 plays that were converted, newest first.
    pub transcodes: Vec<Transcode>,
}

/// Sends a command. The key is part of the address, so an address never gets
/// into an error.
async fn ask<T: DeserializeOwned>(
    connection: &TautulliConnection,
    command: &str,
    query: &[(&str, String)],
) -> Result<T, String> {
    #[derive(serde::Deserialize)]
    struct Envelope {
        response: Answer,
    }
    #[derive(serde::Deserialize)]
    struct Answer {
        #[serde(default)]
        result: String,
        #[serde(default)]
        message: Option<String>,
        #[serde(default)]
        data: serde_json::Value,
    }
    let failed = |err: reqwest::Error| format!("Tautulli: {}", err.without_url());
    let answer = reqwest::Client::builder()
        .redirect(crate::integrations::same_host_redirects())
        .timeout(Duration::from_secs(20))
        .build()
        .map_err(failed)?
        .get(format!("{}/api/v2", connection.url.trim_end_matches('/')))
        .query(&[("apikey", connection.api_key.as_str()), ("cmd", command)])
        .query(query)
        .send()
        .await
        .map_err(failed)?
        .json::<Envelope>()
        .await
        .map_err(failed)?
        .response;
    if answer.result != "success" {
        return Err(format!(
            "Tautulli refused: {}",
            answer.message.unwrap_or_else(|| "no reason given".into())
        ));
    }
    serde_json::from_value(answer.data).map_err(|err| format!("Tautulli: {err}"))
}

/// Plays of the last `days` days, newest first, and how many there are in all.
pub async fn history(
    connection: &TautulliConnection,
    days: u32,
    search: Option<&str>,
    limit: usize,
) -> Result<(i64, Vec<Play>), String> {
    let after = chrono::Local::now() - chrono::Duration::days(i64::from(days));
    let mut query = vec![
        ("grouping", "0".to_string()),
        ("include_activity", "0".to_string()),
        ("after", after.format("%Y-%m-%d").to_string()),
        ("order_column", "date".to_string()),
        ("order_dir", "desc".to_string()),
        ("length", limit.to_string()),
    ];
    if let Some(search) = search {
        query.push(("search", search.to_string()));
    }
    let history: History = ask(connection, "get_history", &query).await?;
    Ok((history.total, history.data))
}

async fn stream_of(connection: &TautulliConnection, row_id: i64) -> Result<Stream, String> {
    static CACHE: OnceLock<Mutex<HashMap<(String, i64), Stream>>> = OnceLock::new();
    let cache = CACHE.get_or_init(Mutex::default);
    let key = (connection.url.clone(), row_id);
    if let Some(stream) = cache.lock().await.get(&key) {
        return Ok(stream.clone());
    }
    let stream: Stream = ask(
        connection,
        "get_stream_data",
        &[("row_id", row_id.to_string())],
    )
    .await?;
    let mut cache = cache.lock().await;
    if cache.len() >= MAX_CACHED {
        cache.clear();
    }
    cache.insert(key, stream.clone());
    Ok(stream)
}

/// How AV1 files played in the last `days` days.
pub async fn playback(connection: &TautulliConnection, days: u32) -> Result<Playback, String> {
    let (_, plays) = history(connection, days, None, MAX_PLAYS).await?;
    let rows: Vec<i64> = plays.iter().map(|play| play.row_id).collect();
    let streams: Vec<Result<Stream, String>> = futures::stream::iter(rows)
        .map(|row_id| stream_of(connection, row_id))
        .buffered(8)
        .collect()
        .await;
    let mut devices: Vec<Device> = Vec::new();
    let mut transcodes = Vec::new();
    for (play, stream) in plays.iter().zip(streams) {
        let stream = stream?;
        if !stream.video_codec.eq_ignore_ascii_case("av1") {
            continue;
        }
        let index = devices
            .iter()
            .position(|device| device.player == play.player && device.platform == play.platform)
            .unwrap_or_else(|| {
                devices.push(Device {
                    player: play.player.clone(),
                    platform: play.platform.clone(),
                    direct: 0,
                    transcoded: 0,
                });
                devices.len() - 1
            });
        if stream.is_transcoded() {
            devices[index].transcoded += 1;
            transcodes.push(Transcode {
                title: play.title.clone(),
                player: play.player.clone(),
                started: play.started,
                quality_profile: stream.quality_profile,
            });
        } else {
            devices[index].direct += 1;
        }
    }
    devices.sort_by_key(|device| std::cmp::Reverse(device.direct + device.transcoded));
    Ok(Playback {
        plays: plays.len(),
        devices,
        transcodes,
    })
}

/// A title without what differs between Plex and a folder name: case,
/// punctuation, accents that were dropped, and a year at the end.
fn plain_title(title: &str) -> String {
    let title = title.trim();
    let title = match title.rsplit_once(" (") {
        Some((name, year))
            if year.len() == 5
                && year.ends_with(')')
                && year[..4].bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            name
        }
        _ => title,
    };
    title
        .replace('&', "and")
        .chars()
        .filter(|character| character.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// The films and shows that somebody played.
#[derive(Debug, Default)]
pub struct Played {
    movies: HashSet<String>,
    shows: HashSet<String>,
}

/// Whether a file is an episode by its name ("S01E02", "1x02") or its folder
/// ("Season 1", "Specials").
fn is_episode(file: &Path) -> bool {
    let folder = file.parent().and_then(Path::file_name);
    let folder = folder.map(|name| name.to_string_lossy().to_lowercase());
    if folder.is_some_and(|name| name.starts_with("season ") || name == "specials") {
        return true;
    }
    let digits = |text: &str, most: usize| {
        (1..=most).contains(&text.len()) && text.bytes().all(|byte| byte.is_ascii_digit())
    };
    let name = file.file_stem().map(|name| name.to_string_lossy());
    name.unwrap_or_default()
        .to_lowercase()
        .split(|character: char| !character.is_alphanumeric())
        .any(|word| {
            // "s01e02e03" holds more than one.
            let long = word.strip_prefix('s').and_then(|rest| {
                let (season, episodes) = rest.split_once('e')?;
                Some(digits(season, 4) && episodes.split('e').all(|episode| digits(episode, 4)))
            });
            let short = word
                .split_once('x')
                .map(|(season, episode)| digits(season, 2) && digits(episode, 3));
            long.unwrap_or(false) || short.unwrap_or(false)
        })
}

impl Played {
    /// Which of them `file` belongs to, by the folder it has in its library:
    /// "/tv/Friends (1994)/Season 01/…" is Friends. An episode is never taken
    /// for a film of the same name. `None` when the file is in no library, so
    /// that nothing can be said about it.
    pub fn find(&self, libraries: &[PathBuf], file: &Path) -> Option<Option<Watched>> {
        let inside = libraries
            .iter()
            .filter_map(|library| file.strip_prefix(library).ok())
            .min_by_key(|inside| inside.as_os_str().len())?;
        let mut parts = inside.components();
        let first = Path::new(parts.next()?.as_os_str());
        // A film right in the library folder goes by its own name.
        let name = if parts.next().is_some() {
            first.file_name()
        } else {
            first.file_stem()
        };
        let title = plain_title(&name?.to_string_lossy());
        Some(if !is_episode(file) && self.movies.contains(&title) {
            Some(Watched::Movie)
        } else if self.shows.contains(&title) {
            Some(Watched::Show)
        } else {
            None
        })
    }
}

/// What was played in the last `days` days.
pub async fn played(connection: &TautulliConnection, days: u32) -> Result<Played, String> {
    const PAGE: usize = 1_000;

    #[derive(serde::Deserialize)]
    struct Row {
        #[serde(default, deserialize_with = "text")]
        title: String,
        /// The show of an episode.
        #[serde(default, deserialize_with = "text")]
        grandparent_title: String,
    }
    #[derive(serde::Deserialize)]
    struct Rows {
        #[serde(default)]
        data: Vec<Row>,
    }

    let after = chrono::Local::now() - chrono::Duration::days(i64::from(days));
    let mut played = Played::default();
    let mut start = 0;
    loop {
        let rows: Rows = ask(
            connection,
            "get_history",
            &[
                ("grouping", "0".to_string()),
                ("after", after.format("%Y-%m-%d").to_string()),
                ("order_column", "date".to_string()),
                ("order_dir", "desc".to_string()),
                ("start", start.to_string()),
                ("length", PAGE.to_string()),
            ],
        )
        .await?;
        let count = rows.data.len();
        for row in rows.data {
            if row.grandparent_title.is_empty() {
                played.movies.insert(plain_title(&row.title));
            } else {
                played.shows.insert(plain_title(&row.grandparent_title));
            }
        }
        played.movies.remove("");
        played.shows.remove("");
        if count < PAGE {
            // A history that is gone must not read as "nobody watches anything".
            if played.movies.is_empty() && played.shows.is_empty() {
                return Err(format!("Tautulli knows of no plays in {days} days"));
            }
            return Ok(played);
        }
        start += count;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use axum::Json;
    use axum::extract::Query;
    use serde_json::{Value, json};

    /// A Tautulli with three plays: AV1 sent as it is, AV1 converted, and HEVC.
    pub(crate) async fn tautulli() -> anyhow::Result<TautulliConnection> {
        let answer = |Query(query): Query<HashMap<String, String>>| async move {
            let asked = |key: &str| query.get(key).map(String::as_str);
            let stream = |codec: &str, decision: &str, quality: &str| {
                json!({"video_codec": codec, "stream_video_decision": decision,
                       "quality_profile": quality})
            };
            let data = match (asked("apikey"), asked("cmd"), asked("row_id")) {
                (Some("SECRETKEY"), Some("get_history"), _) => json!({
                    "recordsFiltered": 3,
                    "data": [
                        {"row_id": 3, "started": 300, "full_title": "Nope", "friendly_name": "Eli",
                         "player": "Living Room", "platform": "tvOS", "media_type": "movie",
                         "percent_complete": 90, "transcode_decision": "direct play",
                         "title": "Nope", "grandparent_title": ""},
                        {"row_id": "2", "started": 200, "full_title": "Inception", "friendly_name": null,
                         "player": "Phone", "platform": "iOS", "transcode_decision": "transcode"},
                        {"row_id": 1, "started": 100, "full_title": "Old film",
                         "player": "Living Room", "platform": "tvOS",
                         "title": "The One with the Cake", "grandparent_title": "Friends"},
                    ],
                }),
                (Some("SECRETKEY"), Some("get_stream_data"), Some("3")) => {
                    stream("av1", "direct play", "Original")
                }
                (Some("SECRETKEY"), Some("get_stream_data"), Some("2")) => {
                    stream("av1", "transcode", "4 Mbps 720p")
                }
                (Some("SECRETKEY"), Some("get_stream_data"), _) => {
                    stream("hevc", "transcode", "Original")
                }
                _ => {
                    return Json::<Value>(json!({"response":
                        {"result": "error", "message": "Invalid apikey", "data": {}}}));
                }
            };
            Json(json!({"response": {"result": "success", "message": null, "data": data}}))
        };
        let app = axum::Router::new().route("/tautulli/api/v2", axum::routing::get(answer));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/tautulli/", listener.local_addr()?);
        tokio::spawn(async move { axum::serve(listener, app).await });
        Ok(TautulliConnection {
            url,
            api_key: "SECRETKEY".to_string(),
        })
    }

    #[tokio::test]
    async fn av1_plays_are_counted_by_device() -> anyhow::Result<()> {
        let connection = tautulli().await?;
        let playback = playback(&connection, 30)
            .await
            .map_err(anyhow::Error::msg)?;
        assert_eq!(playback.plays, 3);
        let device = |player: &str, platform: &str, direct, transcoded| Device {
            player: player.to_string(),
            platform: platform.to_string(),
            direct,
            transcoded,
        };
        assert_eq!(
            playback.devices,
            [
                device("Living Room", "tvOS", 1, 0),
                device("Phone", "iOS", 0, 1),
            ]
        );
        assert_eq!(playback.transcodes.len(), 1);
        assert_eq!(playback.transcodes[0].title, "Inception");
        assert_eq!(playback.transcodes[0].quality_profile, "4 Mbps 720p");
        Ok(())
    }

    #[tokio::test]
    async fn played_titles_are_found_by_their_folder() -> anyhow::Result<()> {
        let played = played(&tautulli().await?, 365)
            .await
            .map_err(anyhow::Error::msg)?;
        let libraries = [PathBuf::from("/tv"), PathBuf::from("/movies")];
        let elsewhere = Path::new("/other/Friends (1994)/Season 01/Friends - S01E01.mkv");
        assert_eq!(played.find(&libraries, elsewhere), None);
        let find = |path: &str| played.find(&libraries, Path::new(path)).flatten();
        assert_eq!(
            find("/tv/Friends (1994)/Season 01/Friends - S01E01.mkv"),
            Some(Watched::Show)
        );
        assert_eq!(
            find("/movies/Nope (2022)/Nope (2022) (Remux-2160p).mkv"),
            Some(Watched::Movie)
        );
        assert_eq!(find("/movies/Nope (2022).mkv"), Some(Watched::Movie));
        assert_eq!(find("/tv/Stargate SG-1/Season 01/Friends.mkv"), None);
        // An episode of a show that shares its name with a film.
        assert_eq!(find("/tv/Nope/Nope - S01E01.mkv"), None);
        assert_eq!(find("/tv/Nope/Season 1/Pilot.mkv"), None);
        assert_eq!(find("/tv/Nope/nope.1x02.mkv"), None);
        assert_eq!(find("/tv/Nope/nope.s01e01e02.mkv"), None);
        assert_eq!(
            find("/movies/Nope (2022)/nope.1920x1080.mkv"),
            Some(Watched::Movie)
        );
        assert_eq!(
            plain_title("Mission: Impossible – Fallout"),
            plain_title("Mission Impossible - Fallout (2018)")
        );
        assert_eq!(plain_title("The Office (US)"), "theofficeus");
        Ok(())
    }

    #[tokio::test]
    async fn an_empty_history_is_not_taken_for_nobody_watching() -> anyhow::Result<()> {
        let empty = || async {
            Json(json!({"response": {"result": "success", "message": null, "data": {"data": []}}}))
        };
        let app = axum::Router::new().route("/api/v2", axum::routing::get(empty));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let connection = TautulliConnection {
            url: format!("http://{}", listener.local_addr()?),
            api_key: "SECRETKEY".to_string(),
        };
        tokio::spawn(async move { axum::serve(listener, app).await });
        let error = played(&connection, 365).await.err().unwrap_or_default();
        assert!(error.contains("no plays"), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn errors_never_hold_the_key() -> anyhow::Result<()> {
        let mut connection = tautulli().await?;
        connection.api_key = "WRONGKEY".to_string();
        let refused = history(&connection, 30, None, 10).await;
        assert_eq!(refused, Err("Tautulli refused: Invalid apikey".to_string()));

        connection.url = "http://127.0.0.1:1".to_string();
        let Err(err) = history(&connection, 30, None, 10).await else {
            anyhow::bail!("nothing listens there");
        };
        assert!(!err.contains("WRONGKEY"), "{err}");
        Ok(())
    }
}
