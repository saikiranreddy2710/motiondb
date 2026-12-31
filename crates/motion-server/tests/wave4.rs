//! Exercise the real PostgreSQL socket path with an independent client.
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, TryStreamExt};
use motion_server::{
    connection::SessionPool, database::Database, pgwire_handler::MotionPgWireFactory,
};
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls};

async fn connect(pool: Arc<SessionPool>) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let factory = MotionPgWireFactory::from_lease(pool.acquire().await);
        pgwire::tokio::process_socket(socket, None, factory)
            .await
            .unwrap();
    });
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=test sslmode=disable",
            addr.port()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move { conn.await.unwrap() });
    client
}

#[tokio::test]
async fn maintenance_through_simple_and_extended_protocol() {
    let c = connect(SessionPool::new(
        Arc::new(Database::open_memory().unwrap()),
        1,
    ))
    .await;
    c.batch_execute(
        "CREATE TABLE jobs (id INT PRIMARY KEY, label TEXT);
        INSERT INTO jobs VALUES (1,'old'),(2,'delete'); VACUUM jobs;
        UPDATE jobs SET label='new' WHERE id=1; DELETE FROM jobs WHERE id=2;
        VACUUM ANALYZE jobs",
    )
    .await
    .unwrap();
    c.execute("ANALYZE jobs", &[]).await.unwrap();
    c.execute("VACUUM", &[]).await.unwrap();
    let row = c.query_one("SELECT label FROM jobs", &[]).await.unwrap();
    assert_eq!(row.get::<_, String>(0), "new");
}

#[tokio::test]
async fn extended_queries_and_pool_reset() {
    tokio::time::timeout(Duration::from_secs(12), async {
        let pool = SessionPool::new(Arc::new(Database::open_memory().unwrap()), 1);
        let a = connect(pool.clone()).await;
        a.batch_execute("CREATE TABLE messages (id INT PRIMARY KEY, body TEXT)")
            .await
            .unwrap();
        let insert = a
            .prepare("INSERT INTO messages (id,body) VALUES ($1,$2)")
            .await
            .unwrap();
        let get = a
            .prepare("SELECT body FROM messages WHERE id=$1")
            .await
            .unwrap();
        for (i, text) in [(1i32, "it's; $1"), (2, "second")] {
            a.execute(&insert, &[&i, &text]).await.unwrap();
            let row = a.query_one(&get, &[&i]).await.unwrap();
            assert_eq!(row.get::<_, String>(0), text);
        }
        a.batch_execute("BEGIN; SAVEPOINT s; DELETE FROM messages WHERE id=1")
            .await
            .unwrap();
        a.batch_execute("ROLLBACK TO s").await.unwrap();
        assert_eq!(
            a.query_one(&get, &[&1i32])
                .await
                .unwrap()
                .get::<_, String>(0),
            "it's; $1"
        );
        a.batch_execute("DELETE FROM messages WHERE id=2")
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(25), pool.acquire())
                .await
                .is_err()
        );
        drop(a);
        let b = connect(pool).await;
        let row = b
            .query_one("SELECT body FROM messages WHERE id=$1", &[&2i32])
            .await
            .unwrap();
        assert_eq!(row.get::<_, String>(0), "second");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn copy_protocol_round_trip_and_atomic_failure() {
    tokio::time::timeout(Duration::from_secs(12), async {
        let client = connect(SessionPool::new(
            Arc::new(Database::open_memory().unwrap()),
            1,
        ))
        .await;
        client
            .batch_execute("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)")
            .await
            .unwrap();
        let sink = client
            .copy_in("COPY docs FROM STDIN WITH (FORMAT csv, HEADER true)")
            .await
            .unwrap();
        tokio::pin!(sink);
        sink.as_mut()
            .send(Bytes::from_static(b"id,body\n1,\"hello,\n"))
            .await
            .unwrap();
        sink.as_mut()
            .send(Bytes::from_static(b"world\"\n2,\"\"\n3,\n"))
            .await
            .unwrap();
        assert_eq!(sink.as_mut().finish().await.unwrap(), 3);
        let data = client
            .copy_out("COPY docs TO STDOUT WITH (FORMAT csv, HEADER true)")
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let out = String::from_utf8(data.concat()).unwrap();
        assert!(out.starts_with("id,body\n"), "{out}");
        assert!(out.contains("1,\"hello,\nworld\"\n"), "{out}");
        assert!(out.contains("2,\"\"\n"));
        assert!(out.contains("3,\n"));
        let sink = client.copy_in("COPY docs FROM STDIN").await.unwrap();
        tokio::pin!(sink);
        sink.as_mut()
            .send(Bytes::from_static(b"4\tnew\n1\tduplicate\n"))
            .await
            .unwrap();
        assert!(sink.as_mut().finish().await.is_err());
        assert!(client
            .query("SELECT body FROM docs WHERE id=4", &[])
            .await
            .unwrap()
            .is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn text_copy_preserves_escapes_and_obeys_savepoints() {
    tokio::time::timeout(Duration::from_secs(12), async {
        let client = connect(SessionPool::new(
            Arc::new(Database::open_memory().unwrap()),
            1,
        ))
        .await;
        client
            .batch_execute(
                "CREATE TABLE logs (id INT PRIMARY KEY, msg TEXT); BEGIN; SAVEPOINT load",
            )
            .await
            .unwrap();
        let sink = client.copy_in("COPY logs FROM STDIN").await.unwrap();
        tokio::pin!(sink);
        sink.as_mut()
            .send(Bytes::from_static(b"1\tone\\ttwo\n2\t\\N\n"))
            .await
            .unwrap();
        assert_eq!(sink.as_mut().finish().await.unwrap(), 2);
        let query = client
            .prepare("SELECT id, msg FROM logs ORDER BY id")
            .await
            .unwrap();
        let rows = client.query(&query, &[]).await.unwrap();
        assert_eq!(rows[0].get::<_, String>(1), "one\ttwo");
        assert_eq!(rows[1].get::<_, Option<String>>(1), None);
        client
            .batch_execute("ROLLBACK TO load; COMMIT")
            .await
            .unwrap();
        assert!(client.query(&query, &[]).await.unwrap().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn binary_copy_round_trip() {
    use tokio_postgres::binary_copy::{BinaryCopyInWriter, BinaryCopyOutStream};
    use tokio_postgres::types::Type;
    tokio::time::timeout(Duration::from_secs(12), async {
        let client = connect(SessionPool::new(
            Arc::new(Database::open_memory().unwrap()),
            1,
        ))
        .await;
        client
            .batch_execute("CREATE TABLE samples (id INT PRIMARY KEY, note TEXT, flag BOOLEAN)")
            .await
            .unwrap();
        let types = [Type::INT4, Type::TEXT, Type::BOOL];
        let sink = client
            .copy_in("COPY samples FROM STDIN (FORMAT binary)")
            .await
            .unwrap();
        let writer = BinaryCopyInWriter::new(sink, &types);
        tokio::pin!(writer);
        writer
            .as_mut()
            .write(&[&42i32, &None::<String>, &true])
            .await
            .unwrap();
        assert_eq!(writer.as_mut().finish().await.unwrap(), 1);
        let stream = client
            .copy_out("COPY samples TO STDOUT (FORMAT binary)")
            .await
            .unwrap();
        let rows = BinaryCopyOutStream::new(stream, &types)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<i32>(0), 42);
        assert_eq!(rows[0].get::<Option<String>>(1), None);
        assert!(rows[0].get::<bool>(2));
    })
    .await
    .unwrap();
}
