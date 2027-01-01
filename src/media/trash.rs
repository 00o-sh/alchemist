//! Keeps replaced originals for a while instead of deleting them.
//!
//! A file is moved to a hidden folder at the top of its library, so that the
//! move is instant and no scan, Plex or Radarr picks the file up again.

use crate::db::{Db, TrashItem, trash};
use crate::error::{AlchemistError, Result};
use std::path::{Path, PathBuf};

pub const FOLDER: &str = ".alchemist-trash";
const DAY_SECS: i64 = 24 * 60 * 60;

/// Moves `file` to the trash of the library it is in, for `days` days.
pub async fn put(
    db: &Db,
    libraries: &[PathBuf],
    file: &Path,
    job_id: i64,
    days: u32,
    now: i64,
) -> Result<TrashItem> {
    let library = libraries
        .iter()
        .filter(|library| file.starts_with(library))
        .max_by_key(|library| library.as_os_str().len())
        .map(PathBuf::as_path)
        .or_else(|| file.parent())
        .ok_or_else(|| problem(format!("{} is in no folder", file.display())))?;
    let item = TrashItem {
        id: 0,
        job_id,
        original_path: text(file)?,
        trash_path: String::new(),
        kind: trash::ORIGINAL.to_string(),
        size_bytes: 0,
        trashed_at: now,
        delete_after: now + i64::from(days) * DAY_SECS,
    };
    move_in(db, &library.join(FOLDER), file, item).await
}

/// Moves `file` into `folder` and lists it as `item`.
async fn move_in(db: &Db, folder: &Path, file: &Path, mut item: TrashItem) -> Result<TrashItem> {
    let name = file
        .file_name()
        .ok_or_else(|| problem(format!("{} has no name", file.display())))?;
    // A folder of its own, so that equal names never meet.
    let own = folder.join(format!("{}-{}", item.trashed_at, rand::random::<u32>()));
    let target = own.join(name);
    item.trash_path = text(&target)?;
    item.size_bytes = i64::try_from(tokio::fs::metadata(file).await?.len()).unwrap_or(i64::MAX);
    tokio::fs::create_dir_all(&own).await?;
    if let Err(err) = tokio::fs::rename(file, &target).await {
        remove_empty_folders(&target).await;
        return Err(err.into());
    }
    match db.add_trash_item(&item).await {
        Ok(id) => {
            item.id = id;
            Ok(item)
        }
        Err(err) => {
            // Not listed means never found again: put it back.
            tokio::fs::rename(&target, file).await?;
            remove_empty_folders(&target).await;
            Err(err)
        }
    }
}

/// What a restore did.
#[derive(Debug, PartialEq, Eq)]
pub struct Restored {
    pub path: PathBuf,
    /// The conversion that gave way to the original, if it was still there.
    pub replaced: Option<PathBuf>,
}

/// Puts a file back where it was. An original takes its place from the
/// conversion, which goes to the trash until the original would have gone.
pub async fn restore(db: &Db, id: i64, now: i64) -> Result<Restored> {
    let item = find(db, id).await?;
    let (from, path) = (
        PathBuf::from(&item.trash_path),
        PathBuf::from(&item.original_path),
    );
    refuse_links(&from).await?;
    if tokio::fs::try_exists(&path).await? {
        return Err(problem(format!(
            "{} exists already; nothing was changed",
            path.display()
        )));
    }
    if let Some(folder) = path.parent() {
        tokio::fs::create_dir_all(folder).await?;
    }
    tokio::fs::rename(&from, &path).await?;
    db.remove_trash_item(id).await?;

    let mut replaced = None;
    if item.kind == trash::ORIGINAL
        && let Some(job) = db.get_job_by_id(item.job_id).await?
        && let converted = PathBuf::from(&job.output_path)
        && converted != path
        && tokio::fs::try_exists(&converted).await?
        && let Some(folder) = trash_folder(&from)
    {
        let gives_way = TrashItem {
            original_path: job.output_path,
            kind: trash::CONVERTED.to_string(),
            trashed_at: now,
            ..item
        };
        move_in(db, folder, &converted, gives_way).await?;
        replaced = Some(converted);
    }
    remove_empty_folders(&from).await;
    Ok(Restored { path, replaced })
}

/// Deletes one file in the trash for good.
pub async fn delete(db: &Db, id: i64) -> Result<()> {
    let item = find(db, id).await?;
    let file = Path::new(&item.trash_path);
    // Whatever the list says, only files in a trash folder are deleted.
    if trash_folder(file).is_none() {
        return Err(problem(format!("{} is not in the trash", file.display())));
    }
    refuse_links(file).await?;
    match tokio::fs::remove_file(file).await {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
        _ => {}
    }
    remove_empty_folders(file).await;
    db.remove_trash_item(id).await
}

/// Deletes every file whose time is up. Returns how many, and their size.
pub async fn empty_expired(db: &Db, now: i64) -> Result<(usize, i64)> {
    let (mut count, mut bytes) = (0, 0);
    for item in db.list_trash().await? {
        if item.delete_after > now {
            break;
        }
        match delete(db, item.id).await {
            Ok(()) => {
                count += 1;
                bytes += item.size_bytes;
            }
            Err(err) => tracing::warn!("Could not delete {}: {err}", item.trash_path),
        }
    }
    Ok((count, bytes))
}

async fn find(db: &Db, id: i64) -> Result<TrashItem> {
    db.get_trash_item(id)
        .await?
        .ok_or(AlchemistError::Database(sqlx::Error::RowNotFound))
}

/// The trash folder that `file` is in.
fn trash_folder(file: &Path) -> Option<&Path> {
    file.ancestors()
        .skip(1)
        .find(|folder| folder.file_name().is_some_and(|name| name == FOLDER))
}

/// A link in place of a folder of the trash would lead to files elsewhere.
async fn refuse_links(file: &Path) -> Result<()> {
    let top = trash_folder(file);
    for folder in file.ancestors().skip(1) {
        match tokio::fs::symlink_metadata(folder).await {
            Ok(found) if found.is_symlink() => {
                return Err(problem(format!("{} is a link", folder.display())));
            }
            _ => {}
        }
        if Some(folder) == top {
            break;
        }
    }
    Ok(())
}

/// Removes the folders a file leaves behind, up to the trash folder itself.
/// One that still holds something is not empty, so it stays.
async fn remove_empty_folders(file: &Path) {
    let Some(top) = trash_folder(file) else {
        return;
    };
    for folder in file.ancestors().skip(1) {
        if tokio::fs::remove_dir(folder).await.is_err() || folder == top {
            return;
        }
    }
}

fn text(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_string)
        .ok_or_else(|| problem(format!("{} is not valid text", path.display())))
}

fn problem(message: String) -> AlchemistError {
    AlchemistError::Io(std::io::Error::other(message))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;

    struct Library {
        root: PathBuf,
        db: Db,
        job_id: i64,
        original: PathBuf,
        converted: PathBuf,
    }

    /// A library with a converted film whose original is still there.
    async fn library() -> anyhow::Result<Library> {
        let root = std::env::temp_dir().join(format!("alchemist_trash_{}", rand::random::<u64>()));
        let film = root.join("films/Film (2001)");
        std::fs::create_dir_all(&film)?;
        let original = film.join("Film.mkv");
        let converted = film.join("Film-alchemist.mkv");
        std::fs::write(&original, "original")?;
        std::fs::write(&converted, "new")?;
        let db = Db::new(root.join("test.db").to_string_lossy().as_ref()).await?;
        db.enqueue_job(&original, &converted, SystemTime::UNIX_EPOCH)
            .await?;
        let job = db
            .get_job_by_input_path(original.to_string_lossy().as_ref())
            .await?
            .ok_or_else(|| anyhow::anyhow!("no job"))?;
        db.update_job_status(job.id, crate::db::JobState::Completed)
            .await?;
        Ok(Library {
            job_id: job.id,
            root,
            db,
            original,
            converted,
        })
    }

    impl Library {
        async fn trash_original(&self, days: u32) -> Result<TrashItem> {
            let libraries = [self.root.clone(), self.root.join("films")];
            put(
                &self.db,
                &libraries,
                &self.original,
                self.job_id,
                days,
                1_000,
            )
            .await
        }

        fn trash_folder(&self) -> PathBuf {
            self.root.join("films").join(FOLDER)
        }
    }

    #[tokio::test]
    async fn an_original_waits_in_its_library_until_its_time_is_up() -> anyhow::Result<()> {
        let library = library().await?;
        let item = library.trash_original(3).await?;
        assert!(!library.original.exists());
        assert!(Path::new(&item.trash_path).starts_with(library.trash_folder()));
        assert_eq!(std::fs::read_to_string(&item.trash_path)?, "original");
        assert_eq!(library.db.list_trash().await?, std::slice::from_ref(&item));
        assert_eq!(item.delete_after, 1_000 + 3 * DAY_SECS);

        assert_eq!(
            empty_expired(&library.db, item.delete_after - 1).await?,
            (0, 0)
        );
        assert!(Path::new(&item.trash_path).exists());
        assert_eq!(empty_expired(&library.db, item.delete_after).await?, (1, 8));
        assert!(!library.trash_folder().exists(), "nothing left behind");
        assert!(library.db.list_trash().await?.is_empty());
        assert!(library.converted.exists());
        library.db.pool.close().await;
        std::fs::remove_dir_all(library.root)?;
        Ok(())
    }

    #[tokio::test]
    async fn a_restored_original_trades_places_with_the_conversion() -> anyhow::Result<()> {
        let library = library().await?;
        let item = library.trash_original(3).await?;
        // Radarr gave the conversion another name since.
        let renamed = library.converted.with_file_name("Film AV1.mkv");
        std::fs::rename(&library.converted, &renamed)?;
        library
            .db
            .set_job_output_path(library.job_id, &renamed)
            .await?;

        let restored = restore(&library.db, item.id, 2_000).await?;
        assert_eq!(restored.path, library.original);
        assert_eq!(restored.replaced.as_ref(), Some(&renamed));
        assert_eq!(std::fs::read_to_string(&library.original)?, "original");
        assert!(!renamed.exists());

        let left = library.db.list_trash().await?;
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].kind, trash::CONVERTED);
        assert_eq!(left[0].delete_after, item.delete_after);

        // The conversion can come back too, without touching the original.
        restore(&library.db, left[0].id, 3_000).await?;
        assert!(renamed.exists() && library.original.exists());
        assert!(library.db.list_trash().await?.is_empty());
        library.db.pool.close().await;
        std::fs::remove_dir_all(library.root)?;
        Ok(())
    }

    #[tokio::test]
    async fn a_restore_never_overwrites_a_file() -> anyhow::Result<()> {
        let library = library().await?;
        let item = library.trash_original(3).await?;
        std::fs::write(&library.original, "another copy")?;
        assert!(restore(&library.db, item.id, 2_000).await.is_err());
        assert_eq!(std::fs::read_to_string(&library.original)?, "another copy");
        assert!(Path::new(&item.trash_path).exists());
        assert!(library.converted.exists());
        assert_eq!(library.db.list_trash().await?.len(), 1);

        delete(&library.db, item.id).await?;
        assert!(!Path::new(&item.trash_path).exists());
        assert!(library.db.list_trash().await?.is_empty());
        library.db.pool.close().await;
        std::fs::remove_dir_all(library.root)?;
        Ok(())
    }

    #[tokio::test]
    async fn only_files_in_a_trash_folder_are_ever_deleted() -> anyhow::Result<()> {
        let library = library().await?;
        let item = TrashItem {
            id: 0,
            job_id: library.job_id,
            original_path: "/gone.mkv".to_string(),
            trash_path: library.converted.to_string_lossy().into_owned(),
            kind: trash::ORIGINAL.to_string(),
            size_bytes: 3,
            trashed_at: 0,
            delete_after: 0,
        };
        library.db.add_trash_item(&item).await?;
        empty_expired(&library.db, 10).await?;
        assert!(library.converted.exists());
        library.db.pool.close().await;
        std::fs::remove_dir_all(library.root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_inside_the_trash_is_not_followed() -> anyhow::Result<()> {
        let library = library().await?;
        let (trash, elsewhere) = (library.root.join(FOLDER), library.root.join("elsewhere"));
        std::fs::create_dir_all(&trash)?;
        std::fs::create_dir_all(&elsewhere)?;
        std::fs::write(elsewhere.join("Film.mkv"), "another film")?;
        std::os::unix::fs::symlink(&elsewhere, trash.join("1-2"))?;
        let item = TrashItem {
            id: 0,
            job_id: library.job_id,
            original_path: library.root.join("back.mkv").to_string_lossy().into_owned(),
            trash_path: trash.join("1-2/Film.mkv").to_string_lossy().into_owned(),
            kind: trash::ORIGINAL.to_string(),
            size_bytes: 3,
            trashed_at: 0,
            delete_after: 0,
        };
        library.db.add_trash_item(&item).await?;
        let listed = library.db.list_trash().await?;
        assert!(restore(&library.db, listed[0].id, 1).await.is_err());
        assert!(delete(&library.db, listed[0].id).await.is_err());
        assert!(elsewhere.join("Film.mkv").exists());
        library.db.pool.close().await;
        std::fs::remove_dir_all(library.root)?;
        Ok(())
    }
}
