//! Wave 5 operations through a real PostgreSQL client.
use motion_server::{
    connection::SessionPool, database::Database, pgwire_handler::MotionPgWireFactory,
};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_postgres::NoTls;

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
