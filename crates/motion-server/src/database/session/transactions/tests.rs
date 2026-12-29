use super::*;

fn pair() -> (Session, Session) {
    let db = Arc::new(Database::open_memory().unwrap());
    let new = |id| {
        Session::new(
            SessionId::new(id),
            db.clone(),
            "motiondb".into(),
            SessionConfig::default(),
        )
    };
    let mut a = new(1);
    a.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    a.execute("INSERT INTO t VALUES (1,10),(2,20)").unwrap();
    (a, new(2))
}

fn value(s: &mut Session) -> i64 {
    s.execute("SELECT v FROM t WHERE id=1")
        .unwrap()
        .as_query()
        .unwrap()
        .scalar()
        .unwrap()
        .to_i64()
        .unwrap()
}

#[test]
fn nested_savepoint_undo_and_release() {
    let (mut a, mut b) = pair();
    assert!(a.execute("SAVEPOINT a").is_err());
    a.execute("BEGIN").unwrap();
    a.execute("UPDATE t SET v=11 WHERE id=1").unwrap();
    a.execute("SAVEPOINT a").unwrap();
    a.execute("UPDATE t SET v=12 WHERE id=1").unwrap();
    a.execute("SAVEPOINT A").unwrap();
    a.execute("DELETE FROM t WHERE id=1").unwrap();
    a.execute("INSERT INTO t VALUES (3,30)").unwrap();
    a.execute("ROLLBACK TO SAVEPOINT a").unwrap();
    assert_eq!(value(&mut a), 12);
    a.execute("RELEASE SAVEPOINT a").unwrap();
    a.execute("ROLLBACK TO a").unwrap();
    assert_eq!(value(&mut a), 11);
    a.execute("ROLLBACK TO a").unwrap();
    assert!(a.execute("ROLLBACK TO unknown").is_err());
    a.execute("COMMIT").unwrap();
    b.execute("INSERT INTO t VALUES (3,30)").unwrap();
    assert_eq!(value(&mut b), 11);
}

#[test]
fn shared_locks_and_rollback_downgrade() {
    let (mut a, mut b) = pair();
    a.execute("BEGIN").unwrap();
    a.execute("SELECT v FROM t WHERE id=1 FOR SHARE").unwrap();
    b.execute("SELECT id FROM t WHERE id=1 FOR SHARE NOWAIT")
        .unwrap();
    assert!(b
        .execute("SELECT * FROM t WHERE id=1 FOR UPDATE NOWAIT")
        .is_err());
    b.execute("UPDATE t SET v=40 WHERE id=2").unwrap();
    a.execute("SAVEPOINT s").unwrap();
    a.execute("SELECT * FROM t WHERE id=1 FOR UPDATE").unwrap();
    assert!(b
        .execute("SELECT * FROM t WHERE id=1 FOR SHARE NOWAIT")
        .is_err());
    a.execute("ROLLBACK TO s").unwrap();
    b.execute("SELECT * FROM t WHERE id=1 FOR SHARE NOWAIT")
        .unwrap();
    assert!(b
        .execute("SELECT * FROM t WHERE id=1 FOR UPDATE NOWAIT")
        .is_err());
    a.rollback().unwrap();
    b.execute("SELECT * FROM t WHERE id=1 FOR UPDATE NOWAIT")
        .unwrap();
}

#[test]
fn writer_waits_and_rechecks_after_commit() {
    let (mut a, mut b) = pair();
    assert_eq!(value(&mut b), 10);
    a.begin().unwrap();
    a.execute("SELECT * FROM t WHERE id=1 FOR UPDATE").unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        b.execute("UPDATE t SET v=v+1 WHERE id=1").unwrap();
        tx.send(value(&mut b)).unwrap();
    });
    assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
    a.execute("UPDATE t SET v=25 WHERE id=1").unwrap();
    a.commit().unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), 26);
    worker.join().unwrap();
}
