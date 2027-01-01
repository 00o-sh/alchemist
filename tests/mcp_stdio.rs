//! `alchemist --mcp` is started by an AI client beside the running server.

use std::path::Path;
use std::process::Stdio;
use std::time::SystemTime;

use alchemist::config::Config;
use alchemist::db::{Db, JobState};

#[tokio::test]
async fn mcp_leaves_the_running_job_of_the_server_alone() -> anyhow::Result<()> {
    let dir = std::env::temp_dir().join(format!("alchemist_mcp_{}", rand::random::<u64>()));
    std::fs::create_dir_all(&dir)?;
    let (config, database) = (dir.join("config.toml"), dir.join("alchemist.db"));
    Config::default().save(&config)?;
    let db = Db::new(&database.to_string_lossy()).await?;
    db.create_user("owner", "hash").await?;
    let input = dir.join("Film.mkv");
    db.enqueue_job(&input, Path::new("/out/Film.mkv"), SystemTime::UNIX_EPOCH)
        .await?;
    let job = db
        .get_job_by_input_path(&input.to_string_lossy())
        .await?
        .ok_or_else(|| anyhow::anyhow!("no job"))?;
    db.update_job_status(job.id, JobState::Encoding).await?;

    // Nothing to read, so it ends by itself.
    let mut mcp = tokio::process::Command::new(env!("CARGO_BIN_EXE_alchemist"))
        .arg("--mcp")
        .env("ALCHEMIST_CONFIG_PATH", &config)
        .env("ALCHEMIST_DB_PATH", &database)
        .env("ALCHEMIST_LOG_DIR", dir.join("logs"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let ended = tokio::time::timeout(std::time::Duration::from_secs(60), mcp.wait()).await??;
    assert!(ended.success(), "{ended}");

    let job = db
        .get_job_by_id(job.id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no job"))?;
    assert_eq!(job.status, JobState::Encoding);
    // Windows keeps the files while the database is open.
    let _ = std::fs::remove_dir_all(dir);
    Ok(())
}
