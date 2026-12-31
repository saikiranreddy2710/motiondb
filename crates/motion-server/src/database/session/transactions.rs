//! Transaction checkpoints and database-local row locks.
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use motion_sql::parser::{FromItem, SelectItem, SelectStatement};
use parking_lot::{Condvar, Mutex};

use super::*;

#[cfg(test)]
mod tests;

#[derive(Clone, Eq, PartialEq, Hash)]
pub(super) struct RowKey(String, String, Vec<Value>);

#[derive(Default)]
pub(in crate::database) struct LockManager {
    // Serialize a scan and its lock acquisition with mutations. Waiting releases
    // this gate and the statement is evaluated again against the latest rows.
    gate: Mutex<()>,
    owners: Mutex<HashMap<RowKey, Vec<(SessionId, bool)>>>,
    changed: Condvar,
    epoch: AtomicU64,
}

impl Session {
    pub(super) fn truncate(&mut self, name: &str) -> DatabaseResult<StatementResult> {
        let manager = &self.database.locks;
        let _gate = manager.gate.lock();
        if manager
            .owners
            .lock()
            .keys()
            .any(|key| key.0 == self.current_database && key.1 == name)
        {
            return Err(DatabaseError::LockConflict);
        }
        let store = self.storage().get_table(name).ok_or_else(|| {
            DatabaseError::ExecutionError(format!("table \"{name}\" does not exist"))
        })?;
        store.clear();
        manager.epoch.fetch_add(1, Ordering::Release);
        Ok(StatementResult::ddl("TRUNCATE TABLE"))
    }

    pub(super) fn row_key(info: &TableInfo, row: &Row) -> Vec<Value> {
        let indices = if info.primary_key.is_empty() {
            &[0][..]
        } else {
            &info.primary_key
        };
        indices
            .iter()
            .map(|&i| row.get(i).cloned().unwrap_or(Value::Null))
            .collect()
    }

    pub(super) fn lock_row(
        &mut self,
        table: &str,
        info: &TableInfo,
        row: &Row,
        exclusive: bool,
    ) -> DatabaseResult<()> {
        let key = RowKey(
            self.current_database.clone(),
            table.into(),
            Self::row_key(info, row),
        );
        let mut owners = self.database.locks.owners.lock();
        let entries = owners.entry(key.clone()).or_default();
        if entries
            .iter()
            .any(|&(id, write)| id != self.id && (write || exclusive))
        {
            return Err(DatabaseError::LockConflict);
        }
        if !entries
            .iter()
            .any(|&(id, write)| id == self.id && (write || !exclusive))
        {
            entries.push((self.id, exclusive));
            self.held.push(key);
        }
        Ok(())
    }

    pub(super) fn release_locks(&mut self, depth: usize) {
        if self.held.len() == depth {
            return;
        }
        let mut owners = self.database.locks.owners.lock();
        for key in self.held.drain(depth..).rev() {
            if let Some(entries) = owners.get_mut(&key) {
                if let Some(index) = entries.iter().rposition(|&(id, _)| id == self.id) {
                    entries.remove(index);
                }
                if entries.is_empty() {
                    owners.remove(&key);
                }
            }
        }
        self.database.locks.changed.notify_all();
    }

    pub(super) fn revert(&mut self, undo: usize, locks: usize) -> DatabaseResult<()> {
        let storage = self.storage();
        while self.undo_log.len() > undo {
            let entry = self.undo_log.last().unwrap();
            let table = match entry {
                UndoEntry::Insert { table, .. }
                | UndoEntry::Delete { table, .. }
                | UndoEntry::Update { table, .. } => table,
            };
            let info = storage.get_table_info(table).ok_or_else(|| {
                DatabaseError::TransactionError(format!("missing table {table} during rollback"))
            })?;
            match entry {
                UndoEntry::Insert { pk_values, .. } => {
                    let row = storage.get_by_key(table, pk_values)?;
                    storage.execute_delete(table, pk_values)?;
                    if let Some(row) = row {
                        self.sync_hnsw_delete(table, &info, &row);
                    }
                }
                UndoEntry::Delete { old_row, .. } => {
                    storage.execute_insert(table, vec![old_row.clone()])?;
                    self.sync_hnsw_update(table, &info, &Row::new(vec![]), old_row);
                }
                UndoEntry::Update { old_row, .. } => {
                    let key = Self::row_key(&info, old_row);
                    let current = storage.get_by_key(table, &key)?;
                    if !storage.execute_update(table, old_row.clone())? {
                        return Err(DatabaseError::TransactionError(
                            "row missing during rollback".into(),
                        ));
                    }
                    if let Some(row) = current {
                        self.sync_hnsw_update(table, &info, &row, old_row);
                    }
                }
            }
            self.undo_log.pop();
        }
        self.result_cache.clear();
        self.database.locks.epoch.fetch_add(1, Ordering::Release);
        self.release_locks(locks);
        Ok(())
    }

    pub(super) fn checkpoint(&mut self, stmt: &Statement) -> DatabaseResult<StatementResult> {
        if !self.in_transaction() {
            return Err(DatabaseError::TransactionError(
                "savepoint requires a transaction".into(),
            ));
        }
        let name = match stmt {
            Statement::Savepoint(name) => {
                self.savepoints
                    .push((name.clone(), self.undo_log.len(), self.held.len()));
                return Ok(StatementResult::transaction("SAVEPOINT"));
            }
            Statement::RollbackTo(name) | Statement::Release(name) => name,
            _ => unreachable!(),
        };
        let i = self
            .savepoints
            .iter()
            .rposition(|(n, ..)| n == name)
            .ok_or_else(|| DatabaseError::TransactionError(format!("unknown savepoint {name}")))?;
        if matches!(stmt, Statement::Release(_)) {
            self.savepoints.truncate(i);
            Ok(StatementResult::transaction("RELEASE"))
        } else {
            let (_, undo, locks) = self.savepoints[i];
            self.revert(undo, locks)?;
            self.savepoints.truncate(i + 1);
            Ok(StatementResult::transaction("ROLLBACK"))
        }
    }

    fn lock_select(
        &mut self,
        select: &SelectStatement,
        sql: &str,
        start: Instant,
    ) -> DatabaseResult<()> {
        let [FromItem::Table(table)] = select.from.as_slice() else {
            return Err(DatabaseError::NotImplemented(
                "locking SELECT requires one base table".into(),
            ));
        };
        if select.distinct
            || !select.group_by.is_empty()
            || !select.ctes.is_empty()
            || select.having.is_some()
        {
            return Err(DatabaseError::NotImplemented(
                "locking grouped, distinct or CTE queries".into(),
            ));
        }
        let info = self
            .storage()
            .get_table_info(&table.table)
            .ok_or_else(|| DatabaseError::ExecutionError("locking requires a base table".into()))?;
        let mut scan = select.clone();
        let lock = scan.row_lock.take().unwrap();
        scan.columns = vec![SelectItem::new(Expr::Wildcard)];
        let result = self.execute_query(
            &Statement::Select(scan),
            &format!("/* lock rows */ {sql}"),
            start,
        )?;
        for row in result.as_query().unwrap().rows() {
            self.lock_row(&table.table, &info, &row, lock.exclusive)?;
        }
        Ok(())
    }

    pub(super) fn run_statement(
        &mut self,
        stmt: &Statement,
        sql: &str,
        start: Instant,
    ) -> DatabaseResult<StatementResult> {
        let db = self.database.clone();
        let epoch = db.locks.epoch.load(Ordering::Acquire);
        if epoch != self.cache_epoch {
            self.result_cache.clear();
            self.cache_epoch = epoch;
        }
        let locking = match stmt {
            Statement::Select(s) if s.row_lock.is_some() => Some(s),
            _ => None,
        };
        let write = matches!(
            stmt,
            Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)
        );
        if stmt.is_ddl() {
            let _gate = db.locks.gate.lock();
            let conflict = db.locks.owners.lock().keys().any(|key| match stmt {
                Statement::DropDatabase { name, .. } => &key.0 == name,
                Statement::DropTable(drop) => {
                    key.0 == self.current_database && drop.names.iter().any(|t| t.table == key.1)
                }
                Statement::AlterTable(alter) => {
                    key.0 == self.current_database && alter.table.table == key.1
                }
                _ => false,
            });
            if conflict {
                return Err(DatabaseError::LockConflict);
            }
            let result = self.execute_statement(stmt, sql, start)?;
            db.locks.epoch.fetch_add(1, Ordering::Release);
            return Ok(result);
        }
        if !write && locking.is_none() {
            return self.execute_statement(stmt, sql, start);
        }
        let mut gate = db.locks.gate.lock();
        let implicit = !self.in_transaction();
        if implicit {
            self.begin()?;
        }
        let depth = (self.undo_log.len(), self.held.len());
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let result = (|| {
                if let Some(select) = locking {
                    self.lock_select(select, sql, start)?;
                }
                self.execute_statement(stmt, sql, start)
            })();
            if result.is_ok() {
                if write {
                    db.locks.epoch.fetch_add(1, Ordering::Release);
                }
                if implicit {
                    if let Err(e) = self.commit() {
                        self.rollback()?;
                        return Err(e);
                    }
                }
                return result;
            }
            self.revert(depth.0, depth.1)?;
            if matches!(result, Err(DatabaseError::LockConflict))
                && !locking.is_some_and(|s| s.row_lock.unwrap().nowait)
                && Instant::now() < deadline
            {
                // Bound the wait even if a transaction completed just before registration.
                db.locks
                    .changed
                    .wait_for(&mut gate, Duration::from_millis(50));
                continue;
            }
            if implicit {
                self.commit()?;
            }
            return result;
        }
    }
}
