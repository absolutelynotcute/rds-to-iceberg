//! Shared v3 manifest list, snapshot and row allocation for both storage backends.
use anyhow::{Result, ensure};
use iceberg::{
    io::FileIO,
    spec::{FormatVersion, ManifestFile, ManifestListWriter, Snapshot, Summary, TableMetadata},
};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

pub fn new_snapshot_id(meta: &TableMetadata) -> (Uuid, i64) {
    loop {
        let uuid = Uuid::new_v4();
        let id = (uuid.as_u128() as i64) & i64::MAX;
        if id > 0 && meta.snapshot_by_id(id).is_none() {
            return (uuid, id);
        }
    }
}

pub async fn snapshot(
    meta: &TableMetadata,
    io: &FileIO,
    list: String,
    id: i64,
    manifests: Vec<ManifestFile>,
    added: u64,
    summary: Summary,
) -> Result<Snapshot> {
    ensure!(
        meta.format_version() == FormatVersion::V3,
        "expected v3 metadata"
    );
    let parent = meta.current_snapshot_id();
    let seq = meta.next_sequence_number();
    let mut writer = ManifestListWriter::v3(
        io.new_output(&list)?.writer().await?,
        id,
        parent,
        seq,
        Some(meta.next_row_id()),
    );
    writer.add_manifests(manifests.into_iter())?;
    ensure!(
        writer.next_row_id() == meta.next_row_id().checked_add(added),
        "invalid v3 row allocation"
    );
    writer.close().await?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
    Ok(Snapshot::builder()
        .with_snapshot_id(id)
        .with_parent_snapshot_id(parent)
        .with_sequence_number(seq)
        .with_row_range(meta.next_row_id(), added)
        .with_timestamp_ms(now.max(meta.last_updated_ms()))
        .with_manifest_list(list)
        .with_schema_id(meta.current_schema_id())
        .with_summary(summary)
        .build())
}
