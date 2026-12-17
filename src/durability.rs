//! SQLite writer policy. Inspect effective values, never switch a live journal.
use anyhow::{Result, ensure};
use sqlx::{Connection, Sqlite, SqliteConnection, SqlitePool, Transaction};

// SQLx Any and SQLite have different decoding bounds. Compile the same
// policy for both drivers so the two writer pools cannot drift apart.
macro_rules! validator {
    ($name:ident, $connection:ty) => {
        async fn $name(db: &mut $connection) -> Result<()> {
            let journal: String = sqlx::query_scalar("PRAGMA main.journal_mode")
                .fetch_one(&mut *db)
                .await?;
            ensure!(
                journal == "delete",
                "unsupported SQLite journal_mode={journal}; expected DELETE; preserve the catalog and sidecars and investigate offline"
            );
            let sync: i64 = sqlx::query_scalar("PRAGMA main.synchronous")
                .fetch_one(&mut *db)
                .await?;
            ensure!(
                matches!(sync, 2 | 3),
                "unsafe SQLite synchronous={sync}; expected FULL or EXTRA"
            );
            for (pragma, expected) in [
                ("PRAGMA read_uncommitted", 0),
                ("PRAGMA foreign_keys", 1),
                ("PRAGMA query_only", 0),
            ] {
                let actual: i64 = sqlx::query_scalar(pragma).fetch_one(&mut *db).await?;
                ensure!(
                    actual == expected,
                    "unsafe SQLite {pragma}={actual}; expected {expected}"
                );
            }
            Ok(())
        }
    };
}
validator!(validate, SqliteConnection);
validator!(validate_catalog, sqlx::AnyConnection);

pub fn catalog_options() -> sqlx::any::AnyPoolOptions {
    sqlx::any::AnyPoolOptions::new()
        .after_connect(|db, _| {
            Box::pin(async move {
                validate_catalog(db)
                    .await
                    .map_err(|err| sqlx::Error::Protocol(err.to_string()))
            })
        })
        .before_acquire(|db, _| {
            Box::pin(async move {
                validate_catalog(db)
                    .await
                    .map_err(|err| sqlx::Error::Protocol(err.to_string()))?;
                Ok(true)
            })
        })
}

// Iceberg opens a private SQLx pool from the URL. Check the same driver
// defaults before creating either pool, without our explicit sync override.
pub async fn preflight(url: &str) -> Result<()> {
    let mut db = SqliteConnection::connect(url).await?;
    let result = validate(&mut db).await;
    db.close().await?;
    result
}

// Acquire the write reservation before inspecting the actual pooled connection.
// No catalog mutations are allowed until all checks have succeeded.
pub async fn begin(db: &SqlitePool) -> Result<Transaction<'static, Sqlite>> {
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    validate(&mut tx).await?;
    Ok(tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unsafe_catalog_connections_are_discarded_before_reuse() -> Result<()> {
        sqlx::any::install_default_drivers();
        let dir = tempfile::tempdir()?;
        let url = format!("sqlite:{}/catalog.db?mode=rwc", dir.path().display());
        let pool = catalog_options().max_connections(2).connect(&url).await?;
        let mut first = pool.acquire().await?;
        let mut second = pool.acquire().await?;
        for db in [&mut first, &mut second] {
            validate_catalog(db).await?;
            sqlx::query("PRAGMA synchronous=OFF")
                .execute(&mut **db)
                .await?;
            assert!(validate_catalog(db).await.is_err());
        }
        drop(first);
        drop(second);
        let mut fresh = pool.acquire().await?;
        validate_catalog(&mut fresh).await?;
        let mut other = pool.acquire().await?;
        validate_catalog(&mut other).await?;
        Ok(())
    }
}
