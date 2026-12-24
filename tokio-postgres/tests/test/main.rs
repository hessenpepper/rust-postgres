#![warn(rust_2018_idioms)]

use bytes::{Bytes, BytesMut};
use futures_channel::mpsc;
use futures_util::{FutureExt, SinkExt, StreamExt, TryStreamExt, join, stream, try_join};
use pin_project_lite::pin_project;
use std::fmt::Write;
use std::future::{self, Future};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time;
use tokio_postgres::error::SqlState;
use tokio_postgres::tls::{NoTls, NoTlsStream};
use tokio_postgres::types::{Kind, Type};
use tokio_postgres::{
    AsyncMessage, Client, Config, Connection, Error, IsolationLevel, SimpleQueryMessage,
};

mod binary_copy;
mod parse;
#[cfg(feature = "runtime")]
mod runtime;
mod types;

pin_project! {
    /// Polls `F` at most `polls_left` times returning `Some(F::Output)` if
    /// [`Future`] returned [`Poll::Ready`] or [`None`] otherwise.
    struct Cancellable<F> {
        #[pin]
        fut: F,
        polls_left: usize,
    }
}

impl<F: Future> Future for Cancellable<F> {
    type Output = Option<F::Output>;

    fn poll(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.fut.poll(ctx) {
            Poll::Ready(r) => Poll::Ready(Some(r)),
            Poll::Pending => {
                *this.polls_left = this.polls_left.saturating_sub(1);
                if *this.polls_left == 0 {
                    Poll::Ready(None)
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

async fn connect_raw(s: &str) -> Result<(Client, Connection<TcpStream, NoTlsStream>), Error> {
    let socket = TcpStream::connect("127.0.0.1:5433").await.unwrap();
    let config = s.parse::<Config>().unwrap();
    config.connect_raw(socket, NoTls).await
}

async fn connect(s: &str) -> Client {
    let (client, connection) = connect_raw(s).await.unwrap();
    let connection = connection.map(|r| r.unwrap());
    tokio::spawn(connection);
    client
}

async fn current_transaction_id(client: &Client) -> i64 {
    client
        .query("SELECT txid_current()", &[])
        .await
        .unwrap()
        .pop()
        .unwrap()
        .get::<_, i64>("txid_current")
}

async fn in_transaction(client: &Client) -> bool {
    current_transaction_id(client).await == current_transaction_id(client).await
}

#[tokio::test]
async fn plain_password_missing() {
    connect_raw("user=pass_user dbname=postgres")
        .await
        .err()
        .unwrap();
}

#[tokio::test]
async fn plain_password_wrong() {
    match connect_raw("user=pass_user password=foo dbname=postgres").await {
        Ok(_) => panic!("unexpected success"),
        Err(ref e) if e.code() == Some(&SqlState::INVALID_PASSWORD) => {}
        Err(e) => panic!("{}", e),
    }
}

#[tokio::test]
async fn plain_password_ok() {
    connect("user=pass_user password=password dbname=postgres").await;
}

#[tokio::test]
async fn md5_password_missing() {
    connect_raw("user=md5_user dbname=postgres")
        .await
        .err()
        .unwrap();
}

#[tokio::test]
async fn md5_password_wrong() {
    match connect_raw("user=md5_user password=foo dbname=postgres").await {
        Ok(_) => panic!("unexpected success"),
        Err(ref e) if e.code() == Some(&SqlState::INVALID_PASSWORD) => {}
        Err(e) => panic!("{}", e),
    }
}

#[tokio::test]
async fn md5_password_ok() {
    connect("user=md5_user password=password dbname=postgres").await;
}

#[tokio::test]
async fn scram_password_missing() {
    connect_raw("user=scram_user dbname=postgres")
        .await
        .err()
        .unwrap();
}

#[tokio::test]
async fn scram_password_wrong() {
    match connect_raw("user=scram_user password=foo dbname=postgres").await {
        Ok(_) => panic!("unexpected success"),
        Err(ref e) if e.code() == Some(&SqlState::INVALID_PASSWORD) => {}
        Err(e) => panic!("{}", e),
    }
}

#[tokio::test]
async fn scram_password_ok() {
    connect("user=scram_user password=password dbname=postgres").await;
}

#[tokio::test]
async fn sync() {
    let client = connect("user=postgres").await;
    client.check_connection().await.unwrap();
}

#[tokio::test]
async fn pipelined_prepare() {
    let client = connect("user=postgres").await;

    let prepare1 = client.prepare("SELECT $1::HSTORE[]");
    let prepare2 = client.prepare("SELECT $1::BIGINT");

    let (statement1, statement2) = try_join!(prepare1, prepare2).unwrap();

    assert_eq!(statement1.params()[0].name(), "_hstore");
    assert_eq!(statement1.columns()[0].type_().name(), "_hstore");

    assert_eq!(statement2.params()[0], Type::INT8);
    assert_eq!(statement2.columns()[0].type_(), &Type::INT8);
}

#[tokio::test]
async fn prepare_type_modifier() {
    let client = connect("user=postgres").await;

    let statement = client
        .prepare("SELECT $1::BIGINT, $2::VARCHAR(7), $3::VARCHAR(101)")
        .await
        .unwrap();

    let varlena_header_length = 4;
    assert_eq!(statement.columns()[0].type_(), &Type::INT8);
    assert_eq!(statement.columns()[0].type_modifier(), -1);
    assert_eq!(statement.columns()[1].type_(), &Type::VARCHAR);
    assert_eq!(
        statement.columns()[1].type_modifier(),
        7 + varlena_header_length
    );
    assert_eq!(statement.columns()[2].type_(), &Type::VARCHAR);
    assert_eq!(
        statement.columns()[2].type_modifier(),
        101 + varlena_header_length
    );
}

#[tokio::test]
async fn insert_select() {
    let client = connect("user=postgres").await;

    client
        .batch_execute("CREATE TEMPORARY TABLE foo (id SERIAL, name TEXT)")
        .await
        .unwrap();

    let insert = client.prepare("INSERT INTO foo (name) VALUES ($1), ($2)");
    let select = client.prepare("SELECT id, name FROM foo ORDER BY id");
    let (insert, select) = try_join!(insert, select).unwrap();

    let insert = client.execute(&insert, &[&"alice", &"bob"]);
    let select = client.query(&select, &[]);
    let (_, rows) = try_join!(insert, select).unwrap();

    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    assert_eq!(rows[0].get::<_, &str>(1), "alice");
    assert_eq!(rows[1].get::<_, i32>(0), 2);
    assert_eq!(rows[1].get::<_, &str>(1), "bob");
}

#[tokio::test]
async fn custom_enum() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TYPE pg_temp.mood AS ENUM (
                'sad',
                'ok',
                'happy'
            )",
        )
        .await
        .unwrap();

    let select = client.prepare("SELECT $1::mood").await.unwrap();

    let ty = &select.params()[0];
    assert_eq!("mood", ty.name());
    assert_eq!(
        &Kind::Enum(vec![
            "sad".to_string(),
            "ok".to_string(),
            "happy".to_string(),
        ]),
        ty.kind(),
    );
}

#[tokio::test]
async fn custom_domain() {
    let client = connect("user=postgres").await;

    client
        .batch_execute("CREATE DOMAIN pg_temp.session_id AS bytea CHECK(octet_length(VALUE) = 16)")
        .await
        .unwrap();

    let select = client.prepare("SELECT $1::session_id").await.unwrap();

    let ty = &select.params()[0];
    assert_eq!("session_id", ty.name());
    assert_eq!(&Kind::Domain(Type::BYTEA), ty.kind());
}

#[tokio::test]
async fn custom_array() {
    let client = connect("user=postgres").await;

    let select = client.prepare("SELECT $1::HSTORE[]").await.unwrap();

    let ty = &select.params()[0];
    assert_eq!("_hstore", ty.name());
    match ty.kind() {
        Kind::Array(ty) => {
            assert_eq!("hstore", ty.name());
            assert_eq!(&Kind::Simple, ty.kind());
        }
        _ => panic!("unexpected kind"),
    }
}

#[tokio::test]
async fn custom_composite() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TYPE pg_temp.inventory_item AS (
                name TEXT,
                supplier INTEGER,
                price NUMERIC
            )",
        )
        .await
        .unwrap();

    let select = client.prepare("SELECT $1::inventory_item").await.unwrap();

    let ty = &select.params()[0];
    assert_eq!(ty.name(), "inventory_item");
    match ty.kind() {
        Kind::Composite(fields) => {
            assert_eq!(fields[0].name(), "name");
            assert_eq!(fields[0].type_(), &Type::TEXT);
            assert_eq!(fields[1].name(), "supplier");
            assert_eq!(fields[1].type_(), &Type::INT4);
            assert_eq!(fields[2].name(), "price");
            assert_eq!(fields[2].type_(), &Type::NUMERIC);
        }
        _ => panic!("unexpected kind"),
    }
}

#[tokio::test]
async fn custom_range() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TYPE pg_temp.floatrange AS RANGE (
                subtype = float8,
                subtype_diff = float8mi
            )",
        )
        .await
        .unwrap();

    let select = client.prepare("SELECT $1::floatrange").await.unwrap();

    let ty = &select.params()[0];
    assert_eq!("floatrange", ty.name());
    assert_eq!(&Kind::Range(Type::FLOAT8), ty.kind());
}

#[tokio::test]
#[allow(clippy::get_first)]
async fn simple_query() {
    let client = connect("user=postgres").await;

    let messages = client
        .simple_query(
            "CREATE TEMPORARY TABLE foo (
                id SERIAL,
                name TEXT
            );
            INSERT INTO foo (name) VALUES ('steven'), ('joe');
            SELECT * FROM foo ORDER BY id;",
        )
        .await
        .unwrap();

    match messages[0] {
        SimpleQueryMessage::CommandComplete(0) => {}
        _ => panic!("unexpected message"),
    }
    match messages[1] {
        SimpleQueryMessage::CommandComplete(2) => {}
        _ => panic!("unexpected message"),
    }
    match &messages[2] {
        SimpleQueryMessage::RowDescription(columns) => {
            assert_eq!(columns.get(0).map(|c| c.name()), Some("id"));
            assert_eq!(columns.get(1).map(|c| c.name()), Some("name"));
        }
        _ => panic!("unexpected message"),
    }
    match &messages[3] {
        SimpleQueryMessage::Row(row) => {
            assert_eq!(row.columns().get(0).map(|c| c.name()), Some("id"));
            assert_eq!(row.columns().get(1).map(|c| c.name()), Some("name"));
            assert_eq!(row.get(0), Some("1"));
            assert_eq!(row.get(1), Some("steven"));
        }
        _ => panic!("unexpected message"),
    }
    match &messages[4] {
        SimpleQueryMessage::Row(row) => {
            assert_eq!(row.columns().get(0).map(|c| c.name()), Some("id"));
            assert_eq!(row.columns().get(1).map(|c| c.name()), Some("name"));
            assert_eq!(row.get(0), Some("2"));
            assert_eq!(row.get(1), Some("joe"));
        }
        _ => panic!("unexpected message"),
    }
    match messages[5] {
        SimpleQueryMessage::CommandComplete(2) => {}
        _ => panic!("unexpected message"),
    }
    assert_eq!(messages.len(), 6);
}

#[tokio::test]
async fn cancel_query_raw() {
    let client = connect("user=postgres").await;

    let socket = TcpStream::connect("127.0.0.1:5433").await.unwrap();
    let cancel_token = client.cancel_token();
    let cancel = cancel_token.cancel_query_raw(socket, NoTls);
    let cancel = time::sleep(Duration::from_millis(100)).then(|()| cancel);

    let sleep = client.batch_execute("SELECT pg_sleep(100)");

    match join!(sleep, cancel) {
        (Err(ref e), Ok(())) if e.code() == Some(&SqlState::QUERY_CANCELED) => {}
        t => panic!("unexpected return: {:?}", t),
    }
}

#[tokio::test]
async fn transaction_commit() {
    let mut client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo(
                id SERIAL,
                name TEXT
            )",
        )
        .await
        .unwrap();

    let transaction = client.transaction().await.unwrap();
    transaction
        .batch_execute("INSERT INTO foo (name) VALUES ('steven')")
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let stmt = client.prepare("SELECT name FROM foo").await.unwrap();
    let rows = client.query(&stmt, &[]).await.unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, &str>(0), "steven");
}

#[tokio::test]
async fn execute_typed() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "
                CREATE TEMPORARY TABLE foo (
                    name TEXT,
                    age INT
                );
                INSERT INTO foo (name, age) VALUES ('alice', 20), ('bob', 30), ('carol', 40);
            ",
        )
        .await
        .unwrap();

    // one row is modified, hence expect 1
    let n = client
        .execute_typed(
            "INSERT INTO foo (name, age) VALUES ($1, $2)",
            &[(&"dave", Type::TEXT), (&39i32, Type::INT4)],
        )
        .await
        .unwrap();

    assert_eq!(n, 1);

    // confirming execution succeeded
    let row = client
        .query_typed_one(
            "SELECT age FROM foo WHERE name = $1",
            &[(&"dave", Type::TEXT)],
        )
        .await
        .unwrap();

    assert_eq!(row.get::<_, i32>(0), 39);

    // there are 4 rows in the table, that will be updated
    let n = client
        .execute_typed("UPDATE foo SET age = $1", &[(&100i32, Type::INT4)])
        .await
        .unwrap();

    assert_eq!(n, 4);
    // no rows are modified, hence expect 0
    let n = client
        .execute_typed("SELECT * FROM foo WHERE age < $1", &[(&50i32, Type::INT4)])
        .await
        .unwrap();
    assert_eq!(n, 0);

    // there are 4 rows in the table, that will be updated
    let n = client
        .execute_typed(
            "UPDATE foo SET age = $1 RETURNING name",
            &[(&200i32, Type::INT4)],
        )
        .await
        .unwrap();

    assert_eq!(n, 4);
}

#[tokio::test]
async fn transaction_rollback() {
    let mut client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo(
                id SERIAL,
                name TEXT
            )",
        )
        .await
        .unwrap();

    let transaction = client.transaction().await.unwrap();
    transaction
        .batch_execute("INSERT INTO foo (name) VALUES ('steven')")
        .await
        .unwrap();
    transaction.rollback().await.unwrap();

    let stmt = client.prepare("SELECT name FROM foo").await.unwrap();
    let rows = client.query(&stmt, &[]).await.unwrap();

    assert_eq!(rows.len(), 0);
}

#[tokio::test]
async fn transaction_future_cancellation() {
    let mut client = connect("user=postgres").await;

    for i in 0.. {
        let done = {
            let txn = client.transaction();
            let fut = Cancellable {
                fut: txn,
                polls_left: i,
            };
            fut.await
                .map(|res| res.expect("transaction failed"))
                .is_some()
        };

        assert!(!in_transaction(&client).await);

        if done {
            break;
        }
    }
}

#[tokio::test]
async fn transaction_commit_future_cancellation() {
    let mut client = connect("user=postgres").await;

    for i in 0.. {
        let done = {
            let txn = client.transaction().await.unwrap();
            let commit = txn.commit();
            let fut = Cancellable {
                fut: commit,
                polls_left: i,
            };
            fut.await
                .map(|res| res.expect("transaction failed"))
                .is_some()
        };

        assert!(!in_transaction(&client).await);

        if done {
            break;
        }
    }
}

#[tokio::test]
async fn transaction_rollback_future_cancellation() {
    let mut client = connect("user=postgres").await;

    for i in 0.. {
        let done = {
            let txn = client.transaction().await.unwrap();
            let rollback = txn.rollback();
            let fut = Cancellable {
                fut: rollback,
                polls_left: i,
            };
            fut.await
                .map(|res| res.expect("transaction failed"))
                .is_some()
        };

        assert!(!in_transaction(&client).await);

        if done {
            break;
        }
    }
}

#[tokio::test]
async fn transaction_rollback_drop() {
    let mut client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo(
                id SERIAL,
                name TEXT
            )",
        )
        .await
        .unwrap();

    let transaction = client.transaction().await.unwrap();
    transaction
        .batch_execute("INSERT INTO foo (name) VALUES ('steven')")
        .await
        .unwrap();
    drop(transaction);

    let stmt = client.prepare("SELECT name FROM foo").await.unwrap();
    let rows = client.query(&stmt, &[]).await.unwrap();

    assert_eq!(rows.len(), 0);
}

#[tokio::test]
async fn transaction_builder() {
    let mut client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo(
                id SERIAL,
                name TEXT
            )",
        )
        .await
        .unwrap();

    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::Serializable)
        .read_only(true)
        .deferrable(true)
        .start()
        .await
        .unwrap();
    transaction
        .batch_execute("INSERT INTO foo (name) VALUES ('steven')")
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let stmt = client.prepare("SELECT name FROM foo").await.unwrap();
    let rows = client.query(&stmt, &[]).await.unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, &str>(0), "steven");
}

#[tokio::test]
async fn transaction_start_with() {
    let mut client = connect("user=postgres").await;

    let (transaction, messages) = client
        .build_transaction()
        .isolation_level(IsolationLevel::Serializable)
        .start_with(
            "SHOW transaction_isolation; \
             CREATE TEMPORARY TABLE foo (id INT); \
             INSERT INTO foo VALUES (1); \
             SELECT id FROM foo",
        )
        .await
        .unwrap();

    // No CommandComplete for START leads; the builder's options apply to the batch. SHOW's
    // completion tag carries no row count, so it reads 0.
    let shape: Vec<String> = messages
        .iter()
        .map(|m| match m {
            SimpleQueryMessage::RowDescription(columns) => format!("columns {}", columns[0].name()),
            SimpleQueryMessage::Row(row) => format!("row {}", row.get(0).unwrap_or("NULL")),
            SimpleQueryMessage::CommandComplete(n) => format!("complete {n}"),
            _ => "other".to_string(),
        })
        .collect();
    assert_eq!(
        shape,
        [
            "columns transaction_isolation",
            "row serializable",
            "complete 0",
            "complete 0",
            "complete 1",
            "columns id",
            "row 1",
            "complete 1",
        ]
    );

    transaction.rollback().await.unwrap();

    // The batch ran inside the transaction: its table went with the rollback.
    let messages = client
        .simple_query("SELECT to_regclass('pg_temp.foo')")
        .await
        .unwrap();
    match &messages[1] {
        SimpleQueryMessage::Row(row) => assert_eq!(row.get(0), None),
        m => panic!("unexpected message {m:?}"),
    }
}

#[tokio::test]
async fn transaction_start_with_empty_sql() {
    let mut client = connect("user=postgres").await;

    let (transaction, messages) = client.build_transaction().start_with("").await.unwrap();
    assert!(messages.is_empty(), "{messages:?}");
    // The transaction is open: its id holds within it.
    let ids = transaction
        .simple_query("SELECT txid_current(); SELECT txid_current()")
        .await
        .unwrap();
    let ids: Vec<&str> = ids
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        })
        .collect();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1]);
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn transaction_start_with_future_cancellation() {
    let mut client = connect("user=postgres").await;

    for sql in ["SELECT 1", "SELECT 1/0"] {
        for i in 0.. {
            let done = {
                let txn = client.build_transaction().start_with(sql);
                let fut = Cancellable {
                    fut: txn,
                    polls_left: i,
                };
                fut.await.is_some()
            };

            assert!(!in_transaction(&client).await, "{sql}, {i} polls");

            if done {
                break;
            }
        }
    }
}

#[tokio::test]
async fn transaction_start_with_on_a_closed_connection() {
    let (mut client, connection) = connect_raw("user=postgres").await.unwrap();
    // The backend's end makes the connection fail; that is the case under test.
    let connection = tokio::spawn(connection);
    let killer = connect("user=postgres").await;

    let pid = match &client
        .simple_query("SELECT pg_backend_pid()")
        .await
        .unwrap()[1]
    {
        SimpleQueryMessage::Row(row) => row.get(0).unwrap().to_string(),
        m => panic!("unexpected message {m:?}"),
    };
    killer
        .batch_execute(&format!("SELECT pg_terminate_backend({pid})"))
        .await
        .unwrap();
    let _ = time::timeout(Duration::from_secs(10), connection)
        .await
        .expect("the connection ends with its backend");
    assert!(client.is_closed());

    let result = time::timeout(
        Duration::from_secs(10),
        client.build_transaction().start_with("SELECT 1"),
    )
    .await
    .expect("no hang on a closed connection");
    assert!(result.is_err());
    drop(result);
    assert!(client.is_closed());
}

#[tokio::test]
async fn copy_in() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo (
                id INTEGER,
                name TEXT
            )",
        )
        .await
        .unwrap();

    let mut stream = stream::iter(
        vec![
            Bytes::from_static(b"1\tjim\n"),
            Bytes::from_static(b"2\tjoe\n"),
        ]
        .into_iter()
        .map(Ok::<_, Error>),
    );
    let mut sink = pin!(client.copy_in("COPY foo FROM STDIN").await.unwrap());
    sink.send_all(&mut stream).await.unwrap();
    let rows = sink.finish().await.unwrap();
    assert_eq!(rows, 2);

    let rows = client
        .query("SELECT id, name FROM foo ORDER BY id", &[])
        .await
        .unwrap();

    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    assert_eq!(rows[0].get::<_, &str>(1), "jim");
    assert_eq!(rows[1].get::<_, i32>(0), 2);
    assert_eq!(rows[1].get::<_, &str>(1), "joe");
}

#[tokio::test]
async fn copy_in_large() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo (
                id INTEGER,
                name TEXT
            )",
        )
        .await
        .unwrap();

    let a = Bytes::from_static(b"0\tname0\n");
    let mut b = BytesMut::new();
    for i in 1..5_000 {
        writeln!(b, "{i}\tname{i}").unwrap();
    }
    let mut c = BytesMut::new();
    for i in 5_000..10_000 {
        writeln!(c, "{i}\tname{i}").unwrap();
    }
    let mut stream = stream::iter(
        vec![a, b.freeze(), c.freeze()]
            .into_iter()
            .map(Ok::<_, Error>),
    );

    let mut sink = pin!(client.copy_in("COPY foo FROM STDIN").await.unwrap());
    sink.send_all(&mut stream).await.unwrap();
    let rows = sink.finish().await.unwrap();
    assert_eq!(rows, 10_000);
}

#[tokio::test]
async fn copy_in_error() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo (
                id INTEGER,
                name TEXT
            )",
        )
        .await
        .unwrap();

    {
        let mut sink = pin!(client.copy_in("COPY foo FROM STDIN").await.unwrap());
        sink.send(Bytes::from_static(b"1\tsteven")).await.unwrap();
    }

    let rows = client
        .query("SELECT id, name FROM foo ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 0);
}

#[tokio::test]
async fn copy_out() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo (
            id SERIAL,
            name TEXT
        );

        INSERT INTO foo (name) VALUES ('jim'), ('joe');",
        )
        .await
        .unwrap();

    let stmt = client.prepare("COPY foo TO STDOUT").await.unwrap();
    let data = client
        .copy_out(&stmt)
        .await
        .unwrap()
        .try_fold(BytesMut::new(), |mut buf, chunk| async move {
            buf.extend_from_slice(&chunk);
            Ok(buf)
        })
        .await
        .unwrap();
    assert_eq!(&data[..], b"1\tjim\n2\tjoe\n");
}

#[tokio::test]
async fn notices() {
    let long_name = "x".repeat(65);
    let (client, mut connection) =
        connect_raw(&format!("user=postgres application_name={long_name}",))
            .await
            .unwrap();

    let (tx, rx) = mpsc::unbounded();
    let stream =
        stream::poll_fn(move |cx| connection.poll_message(cx)).map_err(|e| panic!("{}", e));
    let connection = stream.forward(tx).map(|r| r.unwrap());
    tokio::spawn(connection);

    client
        .batch_execute("DROP DATABASE IF EXISTS noexistdb")
        .await
        .unwrap();

    drop(client);

    let notices = rx
        .filter_map(|m| match m {
            AsyncMessage::Notice(n) => future::ready(Some(n)),
            _ => future::ready(None),
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(notices.len(), 2);
    assert_eq!(
        notices[0].message(),
        "identifier \"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\" \
         will be truncated to \"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\""
    );
    assert_eq!(
        notices[1].message(),
        "database \"noexistdb\" does not exist, skipping"
    );
}

#[tokio::test]
async fn notifications() {
    let (client, mut connection) = connect_raw("user=postgres").await.unwrap();

    let (tx, rx) = mpsc::unbounded();
    let stream =
        stream::poll_fn(move |cx| connection.poll_message(cx)).map_err(|e| panic!("{}", e));
    let connection = stream.forward(tx).map(|r| r.unwrap());
    tokio::spawn(connection);

    client
        .batch_execute(
            "LISTEN test_notifications;
             NOTIFY test_notifications, 'hello';
             NOTIFY test_notifications, 'world';",
        )
        .await
        .unwrap();

    drop(client);

    let notifications = rx
        .filter_map(|m| match m {
            AsyncMessage::Notification(n) => future::ready(Some(n)),
            _ => future::ready(None),
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(notifications.len(), 2);
    assert_eq!(notifications[0].channel(), "test_notifications");
    assert_eq!(notifications[0].payload(), "hello");
    assert_eq!(notifications[1].channel(), "test_notifications");
    assert_eq!(notifications[1].payload(), "world");
}

#[tokio::test]
async fn query_portal() {
    let mut client = connect("user=postgres").await;

    client
        .batch_execute(
            "CREATE TEMPORARY TABLE foo (
                id SERIAL,
                name TEXT
            );

            INSERT INTO foo (name) VALUES ('alice'), ('bob'), ('charlie');",
        )
        .await
        .unwrap();

    let stmt = client
        .prepare("SELECT id, name FROM foo ORDER BY id")
        .await
        .unwrap();

    let transaction = client.transaction().await.unwrap();

    let portal = transaction.bind(&stmt, &[]).await.unwrap();
    let f1 = transaction.query_portal(&portal, 2);
    let f2 = transaction.query_portal(&portal, 2);
    let f3 = transaction.query_portal(&portal, 2);

    let (r1, r2, r3) = try_join!(f1, f2, f3).unwrap();

    assert_eq!(r1.len(), 2);
    assert_eq!(r1[0].get::<_, i32>(0), 1);
    assert_eq!(r1[0].get::<_, &str>(1), "alice");
    assert_eq!(r1[1].get::<_, i32>(0), 2);
    assert_eq!(r1[1].get::<_, &str>(1), "bob");

    assert_eq!(r2.len(), 1);
    assert_eq!(r2[0].get::<_, i32>(0), 3);
    assert_eq!(r2[0].get::<_, &str>(1), "charlie");

    assert_eq!(r3.len(), 0);
}

#[tokio::test]
async fn require_channel_binding() {
    connect_raw("user=postgres channel_binding=require")
        .await
        .err()
        .unwrap();
}

#[tokio::test]
async fn prefer_channel_binding() {
    connect("user=postgres channel_binding=prefer").await;
}

#[tokio::test]
async fn disable_channel_binding() {
    connect("user=postgres channel_binding=disable").await;
}

#[tokio::test]
async fn check_send() {
    fn is_send<T: Send>(_: &T) {}

    let f = connect("user=postgres");
    is_send(&f);
    let mut client = f.await;

    let f = client.prepare("SELECT $1::TEXT");
    is_send(&f);
    let stmt = f.await.unwrap();

    let f = client.query(&stmt, &[&"hello"]);
    is_send(&f);
    drop(f);

    let f = client.execute(&stmt, &[&"hello"]);
    is_send(&f);
    drop(f);

    let f = client.transaction();
    is_send(&f);
    let trans = f.await.unwrap();

    let f = trans.query(&stmt, &[&"hello"]);
    is_send(&f);
    drop(f);

    let f = trans.execute(&stmt, &[&"hello"]);
    is_send(&f);
    drop(f);
}

#[tokio::test]
async fn query_one() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "
                CREATE TEMPORARY TABLE foo (
                    name TEXT
                );
                INSERT INTO foo (name) VALUES ('alice'), ('bob'), ('carol');
            ",
        )
        .await
        .unwrap();

    client
        .query_one("SELECT * FROM foo WHERE name = 'dave'", &[])
        .await
        .err()
        .unwrap();
    client
        .query_one("SELECT * FROM foo WHERE name = 'alice'", &[])
        .await
        .unwrap();
    client
        .query_one("SELECT * FROM foo", &[])
        .await
        .err()
        .unwrap();
}

#[tokio::test]
async fn query_typed_one() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "
                CREATE TEMPORARY TABLE foo (
                    name TEXT,
                    age INT
                );
                INSERT INTO foo (name, age) VALUES ('alice', 20), ('bob', 30), ('carol', 40);
            ",
        )
        .await
        .unwrap();

    // should return exactly one row
    let row = client
        .query_typed_one(
            "SELECT name, age FROM foo WHERE name = $1 AND age = $2",
            &[(&"alice", Type::TEXT), (&20i32, Type::INT4)],
        )
        .await
        .unwrap();

    assert_eq!(row.get::<_, &str>(0), "alice");
    assert_eq!(row.get::<_, i32>(1), 20);

    // dave doesn't exist, hence should return no row
    client
        .query_typed_one(
            "SELECT * FROM foo WHERE name = $1",
            &[(&"dave", Type::TEXT)],
        )
        .await
        .err()
        .unwrap();

    // should return error if the number of rows returned is not exactly one
    client
        .query_typed_one("SELECT * FROM foo", &[])
        .await
        .err()
        .unwrap();

    // should be none because no row is returned
    client
        .query_typed_one(
            "INSERT INTO foo (name, age) VALUES ($1, $2)",
            &[(&"dave", Type::TEXT), (&45i32, Type::INT4)],
        )
        .await
        .err()
        .unwrap();
}

#[tokio::test]
async fn query_opt() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "
                CREATE TEMPORARY TABLE foo (
                    name TEXT
                );
                INSERT INTO foo (name) VALUES ('alice'), ('bob'), ('carol');
            ",
        )
        .await
        .unwrap();

    assert!(
        client
            .query_opt("SELECT * FROM foo WHERE name = 'dave'", &[])
            .await
            .unwrap()
            .is_none()
    );
    client
        .query_opt("SELECT * FROM foo WHERE name = 'alice'", &[])
        .await
        .unwrap()
        .unwrap();
    client
        .query_opt("SELECT * FROM foo", &[])
        .await
        .err()
        .unwrap();
}

#[tokio::test]
async fn query_typed_opt() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "
                CREATE TEMPORARY TABLE foo (
                    name TEXT,
                    age INT
                );
                INSERT INTO foo (name, age) VALUES ('alice', 20), ('bob', 30), ('carol', 40);
            ",
        )
        .await
        .unwrap();

    // should return exactly one row
    let row = client
        .query_typed_opt(
            "SELECT name, age FROM foo WHERE name = $1 AND age = $2",
            &[(&"alice", Type::TEXT), (&20i32, Type::INT4)],
        )
        .await
        .unwrap()
        .unwrap();

    assert_eq!(row.get::<_, &str>(0), "alice");
    assert_eq!(row.get::<_, i32>(1), 20);

    // dave doesn't exist, hence should return no row
    assert!(
        client
            .query_typed_opt(
                "SELECT * FROM foo WHERE name = $1",
                &[(&"dave", Type::TEXT)]
            )
            .await
            .unwrap()
            .is_none()
    );

    // should return error if the number of rows returned is not exactly one or zero
    client
        .query_typed_opt("SELECT * FROM foo", &[])
        .await
        .err()
        .unwrap();

    // should be none because no row is returned
    assert!(
        client
            .query_typed_opt(
                "INSERT INTO foo (name, age) VALUES ($1, $2)",
                &[(&"dave", Type::TEXT), (&45i32, Type::INT4)],
            )
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn deferred_constraint() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "
            CREATE TEMPORARY TABLE t (
                i INT,
                UNIQUE (i) DEFERRABLE INITIALLY DEFERRED
            );
        ",
        )
        .await
        .unwrap();

    client
        .execute("INSERT INTO t (i) VALUES (1)", &[])
        .await
        .unwrap();
    client
        .execute("INSERT INTO t (i) VALUES (1)", &[])
        .await
        .unwrap_err();
}

#[tokio::test]
async fn query_typed_no_transaction() {
    let client = connect("user=postgres").await;

    client
        .batch_execute(
            "
            CREATE TEMPORARY TABLE foo (
                name TEXT,
                age INT
            );
            INSERT INTO foo (name, age) VALUES ('alice', 20), ('bob', 30), ('carol', 40);
        ",
        )
        .await
        .unwrap();

    let rows: Vec<tokio_postgres::Row> = client
        .query_typed(
            "SELECT name, age, 'literal', 5 FROM foo WHERE name <> $1 AND age < $2 ORDER BY age",
            &[(&"alice", Type::TEXT), (&50i32, Type::INT4)],
        )
        .await
        .unwrap();

    assert_eq!(rows.len(), 2);
    let first_row = &rows[0];
    assert_eq!(first_row.get::<_, &str>(0), "bob");
    assert_eq!(first_row.get::<_, i32>(1), 30);
    assert_eq!(first_row.get::<_, &str>(2), "literal");
    assert_eq!(first_row.get::<_, i32>(3), 5);

    let second_row = &rows[1];
    assert_eq!(second_row.get::<_, &str>(0), "carol");
    assert_eq!(second_row.get::<_, i32>(1), 40);
    assert_eq!(second_row.get::<_, &str>(2), "literal");
    assert_eq!(second_row.get::<_, i32>(3), 5);

    // Test for UPDATE that returns no data
    let updated_rows = client
        .query_typed("UPDATE foo set age = 33", &[])
        .await
        .unwrap();
    assert_eq!(updated_rows.len(), 0);
}

#[tokio::test]
async fn query_typed_with_transaction() {
    let mut client = connect("user=postgres").await;

    client
        .batch_execute(
            "
            CREATE TEMPORARY TABLE foo (
                name TEXT,
                age INT
            );
        ",
        )
        .await
        .unwrap();

    let transaction = client.transaction().await.unwrap();

    let rows: Vec<tokio_postgres::Row> = transaction
        .query_typed(
            "INSERT INTO foo (name, age) VALUES ($1, $2), ($3, $4), ($5, $6) returning name, age",
            &[
                (&"alice", Type::TEXT),
                (&20i32, Type::INT4),
                (&"bob", Type::TEXT),
                (&30i32, Type::INT4),
                (&"carol", Type::TEXT),
                (&40i32, Type::INT4),
            ],
        )
        .await
        .unwrap();
    let inserted_values: Vec<(String, i32)> = rows
        .iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, i32>(1)))
        .collect();
    assert_eq!(
        inserted_values,
        [
            ("alice".to_string(), 20),
            ("bob".to_string(), 30),
            ("carol".to_string(), 40)
        ]
    );

    let rows: Vec<tokio_postgres::Row> = transaction
        .query_typed(
            "SELECT name, age, 'literal', 5 FROM foo WHERE name <> $1 AND age < $2 ORDER BY age",
            &[(&"alice", Type::TEXT), (&50i32, Type::INT4)],
        )
        .await
        .unwrap();

    assert_eq!(rows.len(), 2);
    let first_row = &rows[0];
    assert_eq!(first_row.get::<_, &str>(0), "bob");
    assert_eq!(first_row.get::<_, i32>(1), 30);
    assert_eq!(first_row.get::<_, &str>(2), "literal");
    assert_eq!(first_row.get::<_, i32>(3), 5);

    let second_row = &rows[1];
    assert_eq!(second_row.get::<_, &str>(0), "carol");
    assert_eq!(second_row.get::<_, i32>(1), 40);
    assert_eq!(second_row.get::<_, &str>(2), "literal");
    assert_eq!(second_row.get::<_, i32>(3), 5);

    // Test for UPDATE that returns no data
    let updated_rows = transaction
        .query_typed("UPDATE foo set age = 33", &[])
        .await
        .unwrap();
    assert_eq!(updated_rows.len(), 0);
}

#[tokio::test]
async fn transaction_query_typed_pipelined_gives_each_statement_its_own_result() {
    let mut client = connect("user=postgres").await;
    client
        .batch_execute("CREATE TEMPORARY TABLE foo (id INT4)")
        .await
        .unwrap();
    let transaction = client.transaction().await.unwrap();

    let results = transaction
        .query_typed_pipelined(&[
            (
                "INSERT INTO foo VALUES ($1), ($2) RETURNING id",
                &[(&1i32, Type::INT4), (&2i32, Type::INT4)],
            ),
            ("UPDATE foo SET id = id + $1", &[(&10i32, Type::INT4)]),
            ("SELECT id, $1 FROM foo ORDER BY id", &[(&"x", Type::TEXT)]),
        ])
        .await
        .unwrap();
    let rows: Vec<Vec<(i32, usize)>> = results
        .iter()
        .map(|r| {
            let rows = r.as_ref().unwrap();
            rows.iter().map(|row| (row.get(0), row.len())).collect()
        })
        .collect();
    assert_eq!(rows, [vec![(1, 1), (2, 1)], vec![], vec![(11, 2), (12, 2)]]);

    let results = transaction
        .query_typed_pipelined(&[
            ("SAVEPOINT part", &[]),
            ("INSERT INTO foo VALUES ($1)", &[(&3i32, Type::INT4)]),
            ("SELECT 1 / $1", &[(&0i32, Type::INT4)]),
            ("INSERT INTO foo VALUES ($1)", &[(&4i32, Type::INT4)]),
            ("RELEASE SAVEPOINT part", &[]),
        ])
        .await
        .unwrap();
    let codes: Vec<Option<SqlState>> = results
        .iter()
        .map(|r| r.as_ref().err().map(|e| e.code().unwrap().clone()))
        .collect();
    let refused = Some(SqlState::IN_FAILED_SQL_TRANSACTION);
    assert_eq!(
        codes,
        [
            None,
            None,
            Some(SqlState::DIVISION_BY_ZERO),
            refused.clone(),
            refused
        ]
    );

    // The savepoint sent with them takes back what ran, and the transaction goes on.
    transaction
        .batch_execute("ROLLBACK TO SAVEPOINT part")
        .await
        .unwrap();
    let rows = transaction
        .query("SELECT id FROM foo ORDER BY id", &[])
        .await
        .unwrap();
    let ids: Vec<i32> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(ids, [11, 12]);
}

/// The server's answers are held back until all three statements have arrived: a call that waited
/// for one before it sent the next would never end.
#[tokio::test]
async fn transaction_query_typed_pipelined_waits_once() {
    const SYNC: &[u8] = b"S\0\0\0\x04";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // How many Syncs must have been sent before the server's next answer is passed on.
    let (need, needed) = watch::channel(0);
    let (sent, seen) = watch::channel(0);
    tokio::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        let server = TcpStream::connect("127.0.0.1:5433").await.unwrap();
        let (mut from_client, mut to_client) = client.into_split();
        let (mut from_server, mut to_server) = server.into_split();
        tokio::spawn(async move {
            let mut all = vec![];
            let mut buf = [0; 4096];
            loop {
                let n = from_client.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    return;
                }
                all.extend_from_slice(&buf[..n]);
                let syncs = all.windows(SYNC.len()).filter(|w| *w == SYNC).count();
                sent.send_replace(syncs);
                to_server.write_all(&buf[..n]).await.unwrap();
            }
        });
        let mut seen = seen;
        let mut buf = [0; 4096];
        loop {
            let n = from_server.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                return;
            }
            let need = *needed.borrow();
            if seen.wait_for(|n| *n >= need).await.is_err() {
                return;
            }
            to_client.write_all(&buf[..n]).await.unwrap();
        }
    });

    let socket = TcpStream::connect(addr).await.unwrap();
    let config = "user=postgres".parse::<Config>().unwrap();
    let (mut client, connection) = config.connect_raw(socket, NoTls).await.unwrap();
    tokio::spawn(connection.map(|_| ()));
    let transaction = client.transaction().await.unwrap();

    // Nothing sent so far has a Sync: signing in and BEGIN have none.
    need.send_replace(3);
    let results = time::timeout(
        Duration::from_secs(20),
        transaction.query_typed_pipelined(&[
            ("SELECT $1", &[(&1i32, Type::INT4)]),
            ("SELECT $1", &[(&2i32, Type::INT4)]),
            ("SELECT $1", &[(&3i32, Type::INT4)]),
        ]),
    )
    .await
    .expect("the statements were not sent together")
    .unwrap();
    let values: Vec<i32> = results
        .iter()
        .map(|r| r.as_ref().unwrap()[0].get(0))
        .collect();
    assert_eq!(values, [1, 2, 3]);
}

#[tokio::test]
async fn transaction_query_typed_pipelined_sends_all_or_none() {
    let mut client = connect("user=postgres").await;
    client
        .batch_execute("CREATE TEMPORARY TABLE foo (id INT4)")
        .await
        .unwrap();
    let transaction = client.transaction().await.unwrap();

    // A string is not sent as an INT4: the second statement cannot be encoded.
    transaction
        .query_typed_pipelined(&[
            ("INSERT INTO foo VALUES ($1)", &[(&1i32, Type::INT4)]),
            ("INSERT INTO foo VALUES ($1)", &[(&"2", Type::INT4)]),
        ])
        .await
        .err()
        .expect("the batch is refused");

    let row = transaction
        .query_one("SELECT count(*) FROM foo", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 0);
}

/// A column of a type not built in is looked up while a later statement's many rows come in.
#[tokio::test]
async fn transaction_query_typed_pipelined_looks_up_a_type() {
    let mut client = connect("user=postgres").await;
    client
        .batch_execute("CREATE TYPE pg_temp.pipelined_mood AS ENUM ('ok')")
        .await
        .unwrap();
    let transaction = client.transaction().await.unwrap();

    let results = time::timeout(
        Duration::from_secs(20),
        transaction.query_typed_pipelined(&[
            ("SELECT 'ok'::pg_temp.pipelined_mood", &[]),
            (
                "SELECT repeat('x', 100) FROM generate_series(1, 20000)",
                &[],
            ),
        ]),
    )
    .await
    .expect("the look-up waits for an answer nobody reads")
    .unwrap();
    let mood = results[0].as_ref().unwrap();
    assert_eq!(mood[0].columns()[0].type_().name(), "pipelined_mood");
    assert_eq!(results[1].as_ref().unwrap().len(), 20000);
}

#[tokio::test]
async fn query_scalar() {
    let client = connect("user=postgres").await;
    client
        .batch_execute(
            "
            CREATE TEMPORARY TABLE person (
                id serial,
                name text NOT NULL,
                age integer
            );
            INSERT INTO person (name, age) VALUES ('steven', 18);
            INSERT INTO person (name, age) VALUES ('fred', 20);
            INSERT INTO person (name, age) VALUES ('john', NULL);
            ",
        )
        .await
        .unwrap();

    let ages: Vec<i32> = client
        .query_scalar(
            "SELECT age FROM person WHERE name = ANY($1)",
            &[&vec!["steven", "fred"]],
        )
        .await
        .unwrap();
    assert_eq!(ages, vec![18, 20]);

    let error: Error = client
        .query_scalar::<Vec<i32>, _>("SELECT name, age FROM person", &[])
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("query returned an unexpected number of columns")
    );

    let ages: Vec<Option<i32>> = client
        .query_scalar("SELECT age FROM person", &[])
        .await
        .unwrap();
    assert_eq!(ages, vec![Some(18), Some(20), None]);

    let age: i32 = client
        .query_one_scalar("SELECT age FROM person WHERE name = $1", &[&"steven"])
        .await
        .unwrap();
    assert_eq!(age, 18);

    let age: Option<i32> = client
        .query_one_scalar("SELECT age FROM person WHERE name = $1", &[&"john"])
        .await
        .unwrap();
    assert_eq!(age, None);

    let age: Option<i32> = client
        .query_opt_scalar("SELECT age FROM person WHERE name = $1", &[&"bill"])
        .await
        .unwrap();
    assert_eq!(age, None);

    let age: Option<i32> = client
        .query_opt_scalar("SELECT age FROM person WHERE name = $1", &[&"fred"])
        .await
        .unwrap();
    assert_eq!(age, Some(20));
}
