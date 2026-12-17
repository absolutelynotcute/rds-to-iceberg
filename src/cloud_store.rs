//! Immutable S3 writes followed by one conditional catalog publication.
#[path = "reclaim.rs"]
mod reclaim;
use anyhow::{Context, Result, bail, ensure};
use aws_sdk_glue::types::{Column, StorageDescriptor, TableInput};
use aws_sdk_s3::Client;
use bytes::Bytes;
use iceberg::spec::TableMetadata;
pub use reclaim::Cleanup;
use std::env;

pub struct Store {
    s3: Client,
    bucket: String,
    warehouse: String,
    catalog: Catalog,
}
enum Catalog {
    Sql(sqlx::PgPool),
    Glue(aws_sdk_glue::Client),
}

impl Store {
    pub async fn connect() -> Result<Self> {
        let warehouse = env::var("ICE1_WAREHOUSE")?;
        let bucket = warehouse
            .strip_prefix("s3://")
            .context("expected S3 warehouse")?
            .split('/')
            .next()
            .unwrap()
            .to_owned();
        let region = env::var("AWS_REGION")
            .ok()
            .filter(|s| !s.is_empty())
            .or_else(|| env::var("AWS_DEFAULT_REGION").ok().filter(|s| !s.is_empty()))
            .context("missing AWS_REGION or AWS_DEFAULT_REGION")?;
        let mut config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(region));
        let local = env::var("ICE1_S3_ENDPOINT").ok().filter(|s| !s.is_empty());
        if let Some(url) = &local {
            let port = url
                .strip_prefix("http://127.0.0.1:")
                .context("expected loopback endpoint")?
                .parse::<u16>()?;
            ensure!(port != 0);
            config = config.endpoint_url(url).credentials_provider(
                aws_sdk_s3::config::Credentials::new("test", "test", None, None, "local"),
            );
        }
        let config = config.load().await;
        let s3 = Client::from_conf(
            aws_sdk_s3::config::Builder::from(&config)
                .force_path_style(local.is_some())
                .build(),
        );
        let catalog = if let Some(uri) = env::var("ICE1_SQL_URI").ok().filter(|s| !s.is_empty()) {
            ensure!(local.is_some(), "SQL catalog requires local S3");
            Catalog::Sql(
                sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&uri.replacen("postgresql+psycopg2://", "postgresql://", 1))
                    .await?,
            )
        } else {
            Catalog::Glue(aws_sdk_glue::Client::new(&config))
        };
        Ok(Self {
            s3,
            bucket,
            warehouse,
            catalog,
        })
    }
    fn key<'a>(&self, path: &'a str) -> Result<&'a str> {
        ensure!(
            path.strip_prefix(self.warehouse.trim_end_matches('/'))
                .is_some_and(|s| s.starts_with('/'))
                && !path.split('/').any(|s| matches!(s, "." | "..")),
            "outside warehouse"
        );
        Ok(&path["s3://".len() + self.bucket.len() + 1..])
    }
    pub async fn get(&self, path: &str) -> Result<Bytes> {
        let reply = self
            .s3
            .get_object()
            .bucket(&self.bucket)
            .key(self.key(path)?)
            .send()
            .await?;
        let size = reply.content_length().context("missing object size")?;
        ensure!(
            (0..=256 * 1024 * 1024).contains(&size),
            "object exceeds staging limit"
        );
        let data = reply.body.collect().await?.into_bytes();
        ensure!(data.len() as i64 == size, "short object");
        Ok(data)
    }
    pub async fn put(&self, path: &str, data: Bytes) -> Result<()> {
        self.s3
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(path)?)
            .if_none_match("*")
            .body(data.into())
            .send()
            .await?;
        Ok(())
    }
    pub async fn publish(
        &self,
        db: &str,
        name: &str,
        prior: Option<&str>,
        next: &str,
        meta: &TableMetadata,
    ) -> Result<bool> {
        match &self.catalog {
            Catalog::Sql(pool) => {
                let result = if let Some(old) = prior {
                    sqlx::query("UPDATE iceberg_tables SET metadata_location=$1,previous_metadata_location=$2 WHERE catalog_name='ice1' AND table_namespace=$3 AND table_name=$4 AND metadata_location=$2")
                    .bind(next).bind(old).bind(db).bind(name).execute(pool).await?
                } else {
                    sqlx::query("INSERT INTO iceberg_tables(catalog_name,table_namespace,table_name,metadata_location) VALUES('ice1',$1,$2,$3) ON CONFLICT DO NOTHING")
                    .bind(db).bind(name).bind(next).execute(pool).await?
                };
                Ok(result.rows_affected() == 1)
            }
            Catalog::Glue(client) => {
                let mut params = meta.properties().clone();
                let mut version = None;
                if let Some(old) = prior {
                    let current = client
                        .get_table()
                        .database_name(db)
                        .name(name)
                        .send()
                        .await?
                        .table
                        .context("missing Glue table")?;
                    let mut existing = current.parameters.unwrap_or_default();
                    if existing.get("metadata_location").map(String::as_str) != Some(old) {
                        return Ok(false);
                    }
                    version = Some(
                        current
                            .version_id
                            .filter(|v| !v.is_empty())
                            .context("missing Glue version")?,
                    );
                    existing.extend(params);
                    params = existing;
                    params.insert("previous_metadata_location".into(), old.into());
                }
                params.insert("metadata_location".into(), next.into());
                params.insert("table_type".into(), "ICEBERG".into());
                let mut sd = StorageDescriptor::builder().location(meta.location());
                for field in meta.current_schema().as_struct().fields() {
                    let ty = field.field_type.to_string();
                    let ty = match ty.as_str() {
                        "long" => "bigint",
                        "timestamptz" => "timestamp",
                        "string" | "date" | "boolean" | "binary" => &ty,
                        t if t.starts_with("decimal(") => t,
                        _ => bail!("unsupported Glue type {ty}"),
                    };
                    sd = sd.columns(
                        Column::builder()
                            .name(&field.name)
                            .r#type(ty)
                            .parameters("iceberg.field.id", field.id.to_string())
                            .parameters("iceberg.field.current", "true")
                            .parameters("iceberg.field.optional", (!field.required).to_string())
                            .build()?,
                    );
                }
                let input = TableInput::builder()
                    .name(name)
                    .table_type("EXTERNAL_TABLE")
                    .storage_descriptor(sd.build())
                    .set_parameters(Some(params))
                    .build()?;
                if let Some(v) = version {
                    if let Err(err) = client
                        .update_table()
                        .database_name(db)
                        .table_input(input)
                        .version_id(v)
                        .skip_archive(true)
                        .send()
                        .await
                    {
                        if err
                            .as_service_error()
                            .is_some_and(|e| e.is_concurrent_modification_exception())
                        {
                            return Ok(false);
                        }
                        return Err(err.into());
                    }
                } else if let Err(err) = client
                    .create_table()
                    .database_name(db)
                    .table_input(input)
                    .send()
                    .await
                {
                    if err
                        .as_service_error()
                        .is_some_and(|e| e.is_already_exists_exception())
                    {
                        return Ok(false);
                    }
                    return Err(err.into());
                }
                Ok(true)
            }
        }
    }
}
