//! The rest of the REST API over MCP.
//!
//! The hand-written tools in [`super::mcp`] cover everyday work with friendly
//! arguments. Everything else the API offers is an operation in [`OPERATIONS`],
//! reached through `alchemist_api_read` and `alchemist_api_change`. An
//! operation runs through the real router, so it behaves exactly like the REST
//! request. A test compares the router with this file: a new route has to be
//! added to one of the lists, so MCP cannot fall behind the API.

use super::AppState;
use super::mcp::{handler_json, merge_settings};
use super::middleware::{AuthPrincipal, principal_allows};
use axum::{
    body::Body,
    extract::Request,
    http::{Method, header},
};
use serde_json::{Map, Value, json};
use std::fmt::Write as _;
use std::sync::Arc;
use tower::ServiceExt;

pub(super) const READ_TOOL: &str = "alchemist_api_read";
pub(super) const CHANGE_TOOL: &str = "alchemist_api_change";

/// [`Method`] cannot be used in a constant.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Verb {
    Get,
    Post,
    Put,
    Patch,
    Delete,
}

impl Verb {
    fn method(self) -> Method {
        match self {
            Verb::Get => Method::GET,
            Verb::Post => Method::POST,
            Verb::Put => Method::PUT,
            Verb::Patch => Method::PATCH,
            Verb::Delete => Method::DELETE,
        }
    }
}

/// What an operation takes in `body`.
#[derive(Clone, Copy)]
enum Input {
    None,
    /// A JSON object, described for the caller.
    Object(&'static str),
    /// Only the fields to change: they are merged into what `GET` on the same
    /// path returns, and the result is sent.
    Changes,
}

struct Operation {
    name: &'static str,
    method: Verb,
    /// As in the router, without the version prefix.
    path: &'static str,
    /// Changes nothing, whatever its method is.
    reads: bool,
    query: &'static [&'static str],
    input: Input,
    description: &'static str,
}

const fn read(name: &'static str, path: &'static str, description: &'static str) -> Operation {
    Operation {
        name,
        method: Verb::Get,
        path,
        reads: true,
        query: &[],
        input: Input::None,
        description,
    }
}

const fn change(
    name: &'static str,
    method: Verb,
    path: &'static str,
    input: Input,
    description: &'static str,
) -> Operation {
    Operation {
        name,
        method,
        path,
        reads: false,
        query: &[],
        input,
        description,
    }
}

const PROFILE_BODY: &str =
    "{name, preset, codec, quality_profile, hdr_mode, audio_mode, crf_override?, notes?}";
const NOTIFICATION_BODY: &str = "{name, target_type, config_json, events: [..], enabled}";

const OPERATIONS: &[Operation] = &[
    // Library
    read(
        "library_intelligence",
        "/library/intelligence",
        "Duplicate files, wasteful audio, commentary tracks and remux candidates (the Intelligence page).",
    ),
    Operation {
        name: "arr_files",
        method: Verb::Get,
        path: "/arr/files",
        reads: true,
        query: &["search", "page", "limit"],
        input: Input::None,
        description: "Converted files with the quality Radarr or Sonarr has for each, and the name it would give it. new_name is null when the name is right.",
    },
    change(
        "arr_rename",
        Verb::Post,
        "/arr/rename",
        Input::Object("{job_ids?: [..]}, {} for every converted file"),
        "Have Radarr and Sonarr rename converted files after their naming schemes, in the background. Files whose original is still there are left out.",
    ),
    change(
        "arr_quality",
        Verb::Post,
        "/arr/quality",
        Input::Object(
            "{job_ids: [..], quality}, quality by its name in Radarr or Sonarr, such as Remux-2160p",
        ),
        "Set the quality that Radarr or Sonarr has for converted files. Media files are untouched.",
    ),
    Operation {
        name: "watch_history",
        method: Verb::Get,
        path: "/tautulli/history",
        reads: true,
        query: &["days", "search", "limit"],
        input: Input::None,
        description: "What was watched on Plex, newest first, from Tautulli: title, person, device, how much of it, direct play or transcode.",
    },
    Operation {
        name: "playback",
        method: Verb::Get,
        path: "/tautulli/playback",
        reads: true,
        query: &["days"],
        input: Input::None,
        description: "Whether AV1 files played as they are or were converted by Plex, by device, from Tautulli.",
    },
    read(
        "trash",
        "/trash",
        "Replaced originals that wait to be deleted, with the time each one goes.",
    ),
    change(
        "trash_restore",
        Verb::Post,
        "/trash/{id}/restore",
        Input::None,
        "Put a file from the trash back. An original trades places with its conversion and is not converted again.",
    ),
    change(
        "trash_delete",
        Verb::Delete,
        "/trash/{id}",
        Input::None,
        "Delete one file in the trash for good.",
    ),
    read(
        "library_health",
        "/library/health",
        "Summary of the last library health check.",
    ),
    read(
        "library_health_issues",
        "/library/health/issues",
        "Files the health check found damaged or unreadable.",
    ),
    Operation {
        method: Verb::Post,
        input: Input::Object("{path, max_files?}"),
        ..read(
            "library_preview",
            "/library/preview",
            "What Alchemist would do with a sample of the files in a library folder.",
        )
    },
    change(
        "library_reanalyze",
        Verb::Post,
        "/library/reanalyze",
        Input::None,
        "Decide again about every skipped file, for example after lowering a threshold.",
    ),
    change(
        "library_health_scan",
        Verb::Post,
        "/library/health/scan",
        Input::None,
        "Check every finished file for damage.",
    ),
    change(
        "library_health_rescan_file",
        Verb::Post,
        "/library/health/scan/{id}",
        Input::None,
        "Check one file with a health issue again.",
    ),
    change(
        "scan_folders",
        Verb::Post,
        "/scan",
        Input::None,
        "Scan the library folders now.",
    ),
    // Statistics
    read(
        "stats_aggregated",
        "/stats/aggregated",
        "Totals: jobs, sizes, average VMAF, encode time.",
    ),
    read(
        "stats_queue_eta",
        "/stats/queue-eta",
        "How long the queue will take.",
    ),
    read(
        "stats_daily",
        "/stats/daily",
        "Encodes and space saved per day, last 30 days.",
    ),
    read(
        "stats_detailed",
        "/stats/detailed",
        "Sizes, speed and VMAF of recent encodes.",
    ),
    read(
        "stats_skip_reasons",
        "/stats/skip-reasons",
        "Why files were skipped today.",
    ),
    Operation {
        query: &["window", "trends"],
        ..read(
            "stats_top_reasons",
            "/stats/top-reason-codes",
            "Most common skip and failure reasons.",
        )
    },
    // Jobs
    change(
        "jobs_batch",
        Verb::Post,
        "/jobs/batch",
        Input::Object("{action: cancel|delete|restart, ids: [..]}"),
        "Act on several jobs at once.",
    ),
    change(
        "jobs_clear_completed",
        Verb::Post,
        "/jobs/clear-completed",
        Input::None,
        "Archive finished jobs.",
    ),
    Operation {
        query: &["status", "archived"],
        ..change(
            "jobs_clear_history",
            Verb::Post,
            "/jobs/clear-history",
            Input::None,
            "Delete finished jobs from the history. Media files are untouched.",
        )
    },
    change(
        "job_delete",
        Verb::Delete,
        "/jobs/{id}",
        Input::None,
        "Remove one job from the list. Its media files are untouched.",
    ),
    // Engine
    read(
        "engine_mode",
        "/engine/mode",
        "Engine mode and the job limits it computes.",
    ),
    change(
        "engine_mode_set",
        Verb::Post,
        "/engine/mode",
        Input::Object(
            "{mode: background|balanced|throughput, concurrent_jobs_override?, threads_override?}",
        ),
        "Change the engine mode.",
    ),
    change(
        "engine_restart",
        Verb::Post,
        "/engine/restart",
        Input::None,
        "Stop running encodes, queue them again and start over.",
    ),
    read(
        "processor_status",
        "/processor/status",
        "Whether and why the engine is held up.",
    ),
    // Single-file conversions
    Operation {
        method: Verb::Post,
        input: Input::Object("{conversion_job_id, settings}"),
        ..read(
            "conversion_preview",
            "/conversion/preview",
            "The FFmpeg command an uploaded file would be converted with.",
        )
    },
    read(
        "conversion_job",
        "/conversion/jobs/{id}",
        "State of a single-file conversion.",
    ),
    change(
        "conversion_start",
        Verb::Post,
        "/conversion/jobs/{id}/start",
        Input::None,
        "Start a single-file conversion.",
    ),
    change(
        "conversion_delete",
        Verb::Delete,
        "/conversion/jobs/{id}",
        Input::None,
        "Delete a single-file conversion and its uploaded file.",
    ),
    // Settings
    read(
        "settings_all",
        "/settings/bundle",
        "Every setting. Secrets are masked.",
    ),
    change(
        "settings_all_update",
        Verb::Put,
        "/settings/bundle",
        Input::Object(
            "the whole `settings` object from settings_all with your changes in it; leave masked secrets as they are",
        ),
        "Replace all settings, including quality, scanner and integrations.",
    ),
    read(
        "settings_config",
        "/settings/config",
        "config.toml as text. Secrets are masked.",
    ),
    Operation {
        method: Verb::Post,
        input: Input::Object("{raw_toml}"),
        ..read(
            "settings_config_validate",
            "/settings/config/validate",
            "Check a config.toml without saving it.",
        )
    },
    change(
        "settings_config_update",
        Verb::Put,
        "/settings/config",
        Input::Object("{raw_toml}"),
        "Replace config.toml.",
    ),
    read(
        "settings_system",
        "/settings/system",
        "Folder watching, exclude list, update checks.",
    ),
    change(
        "settings_system_update",
        Verb::Post,
        "/settings/system",
        Input::Changes,
        "Change system settings.",
    ),
    read(
        "settings_files",
        "/settings/files",
        "Output naming and whether originals are deleted.",
    ),
    change(
        "settings_files_update",
        Verb::Post,
        "/settings/files",
        Input::Changes,
        "Change file settings. delete_source = true deletes originals after a successful encode, trash_days > 0 keeps them that many days first.",
    ),
    read(
        "settings_hardware",
        "/settings/hardware",
        "GPU choice and CPU fallback.",
    ),
    change(
        "settings_hardware_update",
        Verb::Post,
        "/settings/hardware",
        Input::Changes,
        "Change hardware settings; detects the hardware again.",
    ),
    read(
        "settings_preference",
        "/settings/preferences/{key}",
        "One stored preference.",
    ),
    change(
        "settings_preference_set",
        Verb::Post,
        "/settings/preferences",
        Input::Object("{key, value}"),
        "Store a preference.",
    ),
    read("ui_preferences", "/ui/preferences", "The active theme."),
    change(
        "ui_preferences_set",
        Verb::Post,
        "/ui/preferences",
        Input::Object("{active_theme_id}"),
        "Change the theme.",
    ),
    // Folders and profiles
    read("watch_dirs", "/settings/watch-dirs", "Watched folders."),
    change(
        "watch_dir_add",
        Verb::Post,
        "/settings/watch-dirs",
        Input::Object("{path, is_recursive?}"),
        "Watch another folder. Its files are queued.",
    ),
    change(
        "watch_dir_remove",
        Verb::Delete,
        "/settings/watch-dirs/{id}",
        Input::None,
        "Stop watching a folder.",
    ),
    change(
        "watch_dirs_replace",
        Verb::Post,
        "/settings/folders",
        Input::Object("{dirs: [{path, is_recursive}]}"),
        "Replace the list of watched folders.",
    ),
    change(
        "watch_dir_reanalyze",
        Verb::Post,
        "/settings/watch-dirs/{id}/reanalyze",
        Input::None,
        "Decide again about the skipped files of one folder.",
    ),
    change(
        "watch_dir_profile_set",
        Verb::Patch,
        "/watch-dirs/{id}/profile",
        Input::Object("{profile_id}"),
        "Give a watched folder its own profile, or none with null.",
    ),
    read("profiles", "/profiles", "Library profiles."),
    read(
        "profile_presets",
        "/profiles/presets",
        "Built-in profile presets.",
    ),
    change(
        "profile_create",
        Verb::Post,
        "/profiles",
        Input::Object(PROFILE_BODY),
        "Create a library profile.",
    ),
    change(
        "profile_update",
        Verb::Put,
        "/profiles/{id}",
        Input::Object(PROFILE_BODY),
        "Change a library profile.",
    ),
    change(
        "profile_delete",
        Verb::Delete,
        "/profiles/{id}",
        Input::None,
        "Delete a library profile.",
    ),
    // Notifications and schedule
    read(
        "notifications",
        "/settings/notifications",
        "Notification targets. Secrets are masked.",
    ),
    change(
        "notifications_update",
        Verb::Put,
        "/settings/notifications",
        Input::Object(
            "{daily_summary_time_local?, quiet_hours_enabled?, quiet_hours_start_local?, quiet_hours_end_local?}",
        ),
        "Change quiet hours and the daily summary time.",
    ),
    change(
        "notification_add",
        Verb::Post,
        "/settings/notifications",
        Input::Object(NOTIFICATION_BODY),
        "Add a notification target.",
    ),
    change(
        "notification_test",
        Verb::Post,
        "/settings/notifications/test",
        Input::Object(NOTIFICATION_BODY),
        "Send a test notification.",
    ),
    change(
        "notification_delete",
        Verb::Delete,
        "/settings/notifications/{id}",
        Input::None,
        "Delete a notification target.",
    ),
    read(
        "schedule",
        "/settings/schedule",
        "Hours in which encodes may run.",
    ),
    change(
        "schedule_add",
        Verb::Post,
        "/settings/schedule",
        Input::Object("{start_time: HH:MM, end_time: HH:MM, days_of_week: [0-6], enabled}"),
        "Add a schedule window.",
    ),
    change(
        "schedule_delete",
        Verb::Delete,
        "/settings/schedule/{id}",
        Input::None,
        "Delete a schedule window.",
    ),
    read(
        "api_tokens",
        "/settings/api-tokens",
        "API tokens by name and access, without the tokens.",
    ),
    // System
    read("health", "/health", "Whether the server is up."),
    read("ready", "/ready", "Whether the server can take work."),
    read(
        "system_info",
        "/system/info",
        "Version, platform and FFmpeg version.",
    ),
    read(
        "system_resources",
        "/system/resources",
        "CPU, memory and GPU use right now.",
    ),
    read(
        "system_hardware",
        "/system/hardware",
        "The GPU in use and its encoders.",
    ),
    read(
        "system_hardware_probe_log",
        "/system/hardware/probe-log",
        "How the GPU was detected.",
    ),
    change(
        "system_selftest",
        Verb::Post,
        "/system/selftest",
        Input::None,
        "Encode a short test clip with each encoder.",
    ),
    read(
        "system_update",
        "/system/update",
        "Whether a newer version is out.",
    ),
    change(
        "system_update_check",
        Verb::Post,
        "/system/update/check",
        Input::None,
        "Look for a newer version now.",
    ),
    change(
        "system_update_install",
        Verb::Post,
        "/system/update/install",
        Input::None,
        "Install the newer version where that is supported (not in Docker).",
    ),
    Operation {
        query: &["path"],
        ..read("fs_browse", "/fs/browse", "Folders on the server.")
    },
    read(
        "fs_recommendations",
        "/fs/recommendations",
        "Folders that look like media libraries.",
    ),
    Operation {
        method: Verb::Post,
        input: Input::Object("{directories: [..]}"),
        ..read(
            "fs_preview",
            "/fs/preview",
            "Media files found in folders not yet added.",
        )
    },
    Operation {
        query: &["page", "limit"],
        ..read("logs", "/logs/history", "Server log, newest first.")
    },
    change(
        "logs_clear",
        Verb::Delete,
        "/logs",
        Input::None,
        "Delete the stored server log.",
    ),
    read(
        "setup_status",
        "/setup/status",
        "Whether first-run setup is finished.",
    ),
];

pub(super) fn api_tool_schema(reads: bool) -> Value {
    let names: Vec<&str> = operations(reads).map(|operation| operation.name).collect();
    json!({
        "type": "object",
        "properties": {
            "operation": { "type": "string", "enum": names },
            "id": {
                "type": ["integer", "string"],
                "description": "For operations marked with an id or key."
            },
            "query": {
                "type": "object",
                "description": "Query parameters, for operations that list them."
            },
            "body": {
                "type": "object",
                "description": "Fields to send, for operations that list them."
            }
        },
        "required": ["operation"],
        "additionalProperties": false
    })
}

pub(super) fn api_tool_description(reads: bool) -> String {
    let mut text = String::from(if reads {
        "Read anything else the Alchemist API offers. Operations:"
    } else {
        "Change anything else the Alchemist API can change, exactly like the REST request. Operations:"
    });
    for operation in operations(reads) {
        let _ = write!(text, "\n- {}", operation.name);
        if operation.path.contains('{') {
            text.push_str(if operation.path.contains("{key}") {
                " (id: the key)"
            } else {
                " (id)"
            });
        }
        let _ = write!(text, ": {}", operation.description);
        if !operation.query.is_empty() {
            let _ = write!(text, " query: {}.", operation.query.join(", "));
        }
        match operation.input {
            Input::None => {}
            Input::Object(shape) => {
                let _ = write!(text, " body: {shape}.");
            }
            Input::Changes => {
                text.push_str(
                    " body: only the fields to change, named as the matching read returns them.",
                );
            }
        }
    }
    text
}

fn operations(reads: bool) -> impl Iterator<Item = &'static Operation> {
    OPERATIONS
        .iter()
        .filter(move |operation| operation.reads == reads)
}

/// Runs the operation `arguments` names, for `principal`.
pub(super) async fn call(
    state: &Arc<AppState>,
    principal: AuthPrincipal,
    reads: bool,
    arguments: &Value,
) -> Result<Value, String> {
    let name = arguments
        .get("operation")
        .and_then(Value::as_str)
        .ok_or_else(|| "operation is required".to_string())?;
    let operation = operations(reads)
        .find(|operation| operation.name == name)
        .ok_or_else(|| {
            if operations(!reads).any(|operation| operation.name == name) {
                let other = if reads { CHANGE_TOOL } else { READ_TOOL };
                format!("{name} is an operation of {other}")
            } else {
                format!("unknown operation {name:?}")
            }
        })?;
    let path = operation.fill_path(arguments.get("id"))?;
    if !principal_allows(
        &principal,
        &operation.method.method(),
        &format!("/api{path}"),
    ) {
        return Err(format!(
            "This API token cannot use {name}; it needs a full-access token."
        ));
    }

    let query = object_argument(arguments, "query")?;
    if let Some(unknown) = query
        .keys()
        .find(|key| !operation.query.contains(&key.as_str()))
    {
        return Err(format!("{name} takes no query parameter {unknown:?}"));
    }
    let body = object_argument(arguments, "body")?;
    let body = match operation.input {
        Input::None if body.is_empty() => None,
        Input::None => return Err(format!("{name} takes no body")),
        Input::Object(shape) if body.is_empty() => {
            return Err(format!("{name} needs a body: {shape}"));
        }
        Input::Object(_) => Some(Value::Object(body)),
        Input::Changes if body.is_empty() => {
            return Err(format!("{name} needs the fields to change in body"));
        }
        Input::Changes => {
            let mut current =
                send(state, principal, &Method::GET, &path, &Map::new(), None).await?;
            merge_settings(&mut current, &body)?;
            Some(current)
        }
    };
    send(
        state,
        principal,
        &operation.method.method(),
        &path,
        &query,
        body,
    )
    .await
}

impl Operation {
    fn fill_path(&self, id: Option<&Value>) -> Result<String, String> {
        let Some((before, rest)) = self.path.split_once('{') else {
            return Ok(self.path.to_string());
        };
        let (parameter, after) = rest.split_once('}').unwrap_or((rest, ""));
        let value = match id {
            Some(Value::Number(number)) => number.to_string(),
            Some(Value::String(text)) => text.trim().to_string(),
            _ => String::new(),
        };
        let valid = if parameter == "id" {
            value.parse::<i64>().is_ok_and(|id| id > 0)
        } else {
            !value.is_empty()
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        };
        if !valid {
            return Err(format!("{} needs id: the {parameter}", self.name));
        }
        Ok(format!("{before}{value}{after}"))
    }
}

async fn send(
    state: &Arc<AppState>,
    principal: AuthPrincipal,
    method: &Method,
    path: &str,
    query: &Map<String, Value>,
    body: Option<Value>,
) -> Result<Value, String> {
    let mut uri = path.to_string();
    if !query.is_empty() {
        let pairs = query.iter().map(|(key, value)| {
            let value = value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_string);
            (key, value)
        });
        // Only the encoded query of this URL is used.
        let url = reqwest::Url::parse_with_params("http://localhost/", pairs)
            .map_err(|err| format!("invalid query: {err}"))?;
        let query = url.query().unwrap_or_default();
        uri = format!("{uri}?{query}");
    }
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .extension(principal);
    let body = match body {
        Some(body) => {
            request = request.header(header::CONTENT_TYPE, "application/json");
            Body::from(body.to_string())
        }
        None => Body::empty(),
    };
    let request = request.body(body).map_err(|err| err.to_string())?;
    match super::v1_api_router()
        .with_state(state.clone())
        .oneshot(request)
        .await
    {
        Ok(response) => handler_json(response).await,
        Err(never) => match never {},
    }
}

fn object_argument(arguments: &Value, key: &str) -> Result<Map<String, Value>, String> {
    match arguments.get(key) {
        None | Some(Value::Null) => Ok(Map::new()),
        Some(Value::Object(map)) => Ok(map.clone()),
        Some(_) => Err(format!("{key} must be an object")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// Routes behind the hand-written tools in `super::super::mcp`.
    const OWN_TOOLS: &[(&str, &str)] = &[
        ("GET", "/engine/status"),
        ("POST", "/engine/pause"),
        ("POST", "/engine/resume"),
        ("POST", "/engine/drain"),
        ("POST", "/engine/stop-drain"),
        ("GET", "/stats"),
        ("GET", "/stats/savings"),
        ("GET", "/jobs"),
        ("GET", "/jobs/{id}/details"),
        ("POST", "/jobs/enqueue"),
        ("POST", "/jobs/{id}/cancel"),
        ("POST", "/jobs/{id}/restart"),
        ("POST", "/jobs/{id}/priority"),
        ("POST", "/jobs/restart-failed"),
        ("GET", "/scan/status"),
        ("POST", "/scan/start"),
        ("GET", "/settings/transcode"),
        ("POST", "/settings/transcode"),
    ];

    /// Routes MCP leaves out, each for the reason given.
    const LEFT_OUT: &[(&str, &str, &str)] = &[
        ("GET", "/mcp", "MCP itself"),
        ("POST", "/mcp", "MCP itself"),
        ("POST", "/auth/login", "MCP callers already hold a token"),
        (
            "POST",
            "/auth/logout",
            "MCP callers have no browser session",
        ),
        ("POST", "/setup/complete", "runs before there is a token"),
        (
            "POST",
            "/settings/api-tokens",
            "the answer holds a new secret",
        ),
        (
            "DELETE",
            "/settings/api-tokens/{id}",
            "would let an agent lock people out",
        ),
        ("GET", "/events", "an endless stream"),
        (
            "POST",
            "/webhooks/arr",
            "called by Radarr and Sonarr; alchemist_enqueue_file does the same",
        ),
        ("POST", "/conversion/uploads", "a file upload"),
        ("GET", "/conversion/jobs/{id}/download", "a file download"),
        ("POST", "/system/backup", "a file download"),
        ("POST", "/system/backup/validate-restore", "a file upload"),
        (
            "GET",
            "/logs/download",
            "a file download; the logs operation reads the same log",
        ),
    ];

    /// `(METHOD, path)` of every route in `v1_api_router`, read from its source.
    fn router_routes() -> BTreeSet<(String, String)> {
        let source = include_str!("mod.rs");
        let start = source.find("fn v1_api_router()").unwrap_or_default();
        let body = &source[start..];
        let body = &body[..body.find("\n}\n").unwrap_or(body.len())];
        let mut routes = BTreeSet::new();
        for route in body.split(".route(").skip(1) {
            let path = route.split('"').nth(1).unwrap_or_default().to_string();
            for method in ["get", "post", "put", "patch", "delete"] {
                let called = route.match_indices(&format!("{method}(")).any(|(at, _)| {
                    !route[..at]
                        .chars()
                        .next_back()
                        .is_some_and(|c| c.is_alphanumeric() || c == '_')
                });
                if called {
                    routes.insert((method.to_uppercase(), path.clone()));
                }
            }
        }
        routes
    }

    #[test]
    fn every_api_route_is_reachable_over_mcp_or_left_out_for_a_reason() {
        let mut covered = BTreeSet::new();
        let operations = OPERATIONS
            .iter()
            .map(|operation| (operation.method.method().to_string(), operation.path));
        let own = OWN_TOOLS
            .iter()
            .map(|(method, path)| (method.to_string(), *path));
        let left_out = LEFT_OUT
            .iter()
            .map(|(method, path, _)| (method.to_string(), *path));
        for (method, path) in operations.chain(own).chain(left_out) {
            assert!(
                covered.insert((method.clone(), path.to_string())),
                "{method} {path} is listed twice"
            );
        }
        let routes = router_routes();
        assert!(routes.len() > 100, "found only {} routes", routes.len());
        let missing: Vec<_> = routes.difference(&covered).collect();
        let gone: Vec<_> = covered.difference(&routes).collect();
        assert!(missing.is_empty(), "API routes without MCP: {missing:?}");
        assert!(gone.is_empty(), "no longer in the API: {gone:?}");
    }

    #[test]
    fn operation_names_are_unique() {
        let names: BTreeSet<_> = OPERATIONS.iter().map(|operation| operation.name).collect();
        assert_eq!(names.len(), OPERATIONS.len());
    }

    #[test]
    fn ids_cannot_reach_another_route() {
        let find = |name: &str| OPERATIONS.iter().find(|operation| operation.name == name);
        let (Some(job), Some(preference)) = (find("job_delete"), find("settings_preference"))
        else {
            panic!("missing operation");
        };
        assert_eq!(job.fill_path(Some(&json!(7))), Ok("/jobs/7".to_string()));
        assert_eq!(job.fill_path(Some(&json!("7"))), Ok("/jobs/7".to_string()));
        for bad in [
            json!("7/cancel"),
            json!(0),
            json!(-1),
            json!("../x"),
            Value::Null,
        ] {
            assert!(job.fill_path(Some(&bad)).is_err(), "{bad}");
            assert!(preference.fill_path(Some(&json!("a/../b"))).is_err());
        }
        assert!(job.fill_path(None).is_err());
    }
}
