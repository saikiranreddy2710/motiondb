//! Serialize net SQL changes before releasing locks or allowing a disk flush.
use super::*;
use motion_common::types::PageId;
use motion_sql::storage::RowEncoder;
use motion_wal::{DeletePayload, InsertPayload, UpdatePayload};
use std::collections::HashSet;

impl Session {
    pub(super) fn journal_commit(&self) -> DatabaseResult<()> {
        if self.undo_log.is_empty()
            || self.current_database != super::super::engine::DEFAULT_DATABASE_NAME
            || self.database.config().wal_archive_dir.is_none()
        {
            return Ok(());
        }
        let wal = self
            .database
            .wal
            .as_ref()
            .ok_or_else(|| DatabaseError::InvalidState("WAL unavailable".into()))?;
        let _guard = self.database.wal_commit.lock();
        let id = TxnId::new(wal.next_lsn().as_u64());
        let storage = self.storage();
        let mut seen = HashSet::new();
        let error =
            |e: motion_wal::WalError| DatabaseError::Internal(format!("WAL write failed: {e}"));
        // The first undo entry contains the pre-transaction image. The live
        // row contains the final image, including any savepoint rollbacks.
        for change in &self.undo_log {
            let table = match change {
                UndoEntry::Insert { table, .. }
                | UndoEntry::Update { table, .. }
                | UndoEntry::Delete { table, .. } => table,
            };
            let info = storage.get_table_info(table).ok_or_else(|| {
                DatabaseError::InvalidState(format!("missing table {table} at commit"))
            })?;
            let (keys, before) = match change {
                UndoEntry::Insert { pk_values, .. } => (pk_values.clone(), None),
                UndoEntry::Update { old_row, .. } | UndoEntry::Delete { old_row, .. } => {
                    (Self::row_key(&info, old_row), Some(old_row))
                }
            };
            let after = storage.get_by_key(table, &keys)?;
            // Mark even a net no-op (INSERT followed by DELETE), so the later
            // DELETE is never emitted for a row that did not exist at BEGIN.
            if !seen.insert((info.table_id, keys)) {
                continue;
            }
            let Some(row) = before.or(after.as_ref()) else {
                continue;
            };
            let columns = if info.primary_key.is_empty() {
                vec![0]
            } else {
                info.primary_key.clone()
            };
            let encoder = RowEncoder::new(info.table_id, columns, info.schema);
            let key = encoder.encode_key(row)?.to_vec().into();
            let page_id = PageId::new(info.table_id);
            match (before, after.as_ref()) {
                (None, Some(new)) => wal.log_insert(
                    id,
                    InsertPayload {
                        page_id,
                        slot_id: 0,
                        key,
                        value: encoder.encode_value(new)?.to_vec().into(),
                    },
                ),
                (Some(old), None) => wal.log_delete(
                    id,
                    DeletePayload {
                        page_id,
                        slot_id: 0,
                        key,
                        value: encoder.encode_value(old)?.to_vec().into(),
                    },
                ),
                (Some(old), Some(new)) => wal.log_update(
                    id,
                    UpdatePayload {
                        page_id,
                        slot_id: 0,
                        key,
                        old_value: encoder.encode_value(old)?.to_vec().into(),
                        new_value: encoder.encode_value(new)?.to_vec().into(),
                    },
                ),
                (None, None) => continue,
            }
            .map_err(error)?;
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        wal.log_commit(id, now.as_micros() as u64).map_err(error)?;
        Ok(())
    }
}
