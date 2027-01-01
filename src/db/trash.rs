use super::Db;
use crate::error::Result;

pub const ORIGINAL: &str = "original";
pub const CONVERTED: &str = "converted";

/// A file in the trash. Times are Unix seconds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, sqlx::FromRow)]
pub struct TrashItem {
    pub id: i64,
    pub job_id: i64,
    /// Where the file was.
    pub original_path: String,
    pub trash_path: String,
    pub kind: String,
    pub size_bytes: i64,
    pub trashed_at: i64,
    pub delete_after: i64,
}

impl Db {
    /// Every file in the trash, the next one to go first.
    pub async fn list_trash(&self) -> Result<Vec<TrashItem>> {
        Ok(
            sqlx::query_as("SELECT * FROM trash ORDER BY delete_after, id")
                .fetch_all(&self.pool)
                .await?,
        )
    }

    pub async fn get_trash_item(&self, id: i64) -> Result<Option<TrashItem>> {
        Ok(sqlx::query_as("SELECT * FROM trash WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?)
    }

    /// Adds a file to the trash list. The id in `item` is not used.
    pub async fn add_trash_item(&self, item: &TrashItem) -> Result<i64> {
        Ok(sqlx::query(
            "INSERT INTO trash
                (job_id, original_path, trash_path, kind, size_bytes, trashed_at, delete_after)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(item.job_id)
        .bind(&item.original_path)
        .bind(&item.trash_path)
        .bind(&item.kind)
        .bind(item.size_bytes)
        .bind(item.trashed_at)
        .bind(item.delete_after)
        .execute(&self.pool)
        .await?
        .last_insert_rowid())
    }

    pub async fn remove_trash_item(&self, id: i64) -> Result<()> {
        sqlx::query("DELETE FROM trash WHERE id = ?")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
