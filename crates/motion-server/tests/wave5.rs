//! Wave 5 operations through a real PostgreSQL client.
use motion_server::{
    connection::SessionPool, database::Database, pgwire_handler::MotionPgWireFactory,
};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_postgres::NoTls;

#[test]
fn archived_sql_commits_respect_rollback_and_restart() {
    use motion_server::database::DatabaseConfig;
    use motion_wal::{reader::WalReader, RecordType, WalConfig};
    let temp = tempfile::tempdir().unwrap();
    let archive = temp.path().join("archive");
    let mut config = DatabaseConfig::with_path(temp.path().to_string_lossy().to_string());
    config.wal_archive_dir = Some(archive.clone());
    {
        let db = Arc::new(Database::open(config.clone()).unwrap());
        db.execute_batch(
            "CREATE TABLE items (id INT PRIMARY KEY, title TEXT);
            BEGIN; INSERT INTO items VALUES (1,'kept');
            INSERT INTO items VALUES (3,'temporary'); DELETE FROM items WHERE id=3; SAVEPOINT s;
            INSERT INTO items VALUES (2,'discard'); ROLLBACK TO s; COMMIT;
            BEGIN; DELETE FROM items WHERE id=1; ROLLBACK;
            UPDATE items SET title='new' WHERE id=1",
        )
        .unwrap();
        db.try_close().unwrap();
    }
    {
        let db = Arc::new(Database::open(config).unwrap());
        db.execute("DELETE FROM items WHERE id=1").unwrap();
        db.try_close().unwrap();
    }
    let mut reader = WalReader::new(Arc::new(WalConfig::new(archive)));
    reader.open_all_segments().unwrap();
    let kinds: Vec<_> = reader
        .iter()
        .map(|r| r.unwrap().header.record_type)
        .collect();
    use RecordType::*;
    assert_eq!(
        kinds,
        vec![
            SegmentHeader,
            Insert,
            Commit,
            Update,
            Commit,
            SegmentHeader,
            Delete,
            Commit
        ]
    );
}

#[tokio::test]
async fn live_statement_statistics() {
    let db = Arc::new(Database::open_memory().unwrap());
    db.execute_batch(
        "CREATE TABLE jobs (id INT PRIMARY KEY, body TEXT); INSERT INTO jobs VALUES (1,'private')",
    )
    .unwrap();
    assert!(db.execute("INSERT INTO jobs VALUES (1,'other')").is_err());
    let pool = SessionPool::new(db, 1);
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = socket.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (s, _) = socket.accept().await.unwrap();
        pgwire::tokio::process_socket(
            s,
            None,
            MotionPgWireFactory::from_lease(pool.acquire().await),
        )
        .await
        .unwrap();
    });
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=test sslmode=disable"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move { conn.await.unwrap() });
    let get = client
        .prepare("SELECT id FROM jobs WHERE body = $1")
        .await
        .unwrap();
    let view = client
        .prepare(
            "SELECT query,calls,rows,errors,mean_exec_time FROM pg_stat_statements ORDER BY query",
        )
        .await
        .unwrap();
    for (i, value) in ["private", "miss"].into_iter().enumerate() {
        client.query(&get, &[&value]).await.unwrap();
        let data = client.query(&view, &[]).await.unwrap();
        assert_eq!(data.len(), 2);
        assert_eq!(data[0].get::<_, i64>(3), 1);
        assert_eq!(data[1].get::<_, i64>(1), i as i64 + 1);
        assert_eq!(data[1].get::<_, i64>(2), 1);
        assert!(data[1].get::<_, f64>(4) >= 0.0);
        for row in data {
            assert!(!row.get::<_, String>(0).contains("private"));
        }
    }
}
