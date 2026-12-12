use crate::{Client, Error, SimpleQueryMessage, Transaction};

/// The isolation level of a database transaction.
#[derive(Debug, Copy, Clone)]
#[non_exhaustive]
pub enum IsolationLevel {
    /// Equivalent to `ReadCommitted`.
    ReadUncommitted,

    /// An individual statement in the transaction will see rows committed before it began.
    ReadCommitted,

    /// All statements in the transaction will see the same view of rows committed before the first query in the
    /// transaction.
    RepeatableRead,

    /// The reads and writes in this transaction must be able to be committed as an atomic "unit" with respect to reads
    /// and writes of all other concurrent serializable transactions without interleaving.
    Serializable,
}

/// A builder for database transactions.
pub struct TransactionBuilder<'a> {
    client: &'a mut Client,
    isolation_level: Option<IsolationLevel>,
    read_only: Option<bool>,
    deferrable: Option<bool>,
}

impl<'a> TransactionBuilder<'a> {
    pub(crate) fn new(client: &'a mut Client) -> TransactionBuilder<'a> {
        TransactionBuilder {
            client,
            isolation_level: None,
            read_only: None,
            deferrable: None,
        }
    }

    /// Sets the isolation level of the transaction.
    pub fn isolation_level(mut self, isolation_level: IsolationLevel) -> Self {
        self.isolation_level = Some(isolation_level);
        self
    }

    /// Sets the access mode of the transaction.
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = Some(read_only);
        self
    }

    /// Sets the deferrability of the transaction.
    ///
    /// If the transaction is also serializable and read only, creation of the transaction may block, but when it
    /// completes the transaction is able to run with less overhead and a guarantee that it will not be aborted due to
    /// serialization failure.
    pub fn deferrable(mut self, deferrable: bool) -> Self {
        self.deferrable = Some(deferrable);
        self
    }

    /// Begins the transaction.
    ///
    /// The transaction will roll back by default - use the `commit` method to commit it.
    pub async fn start(self) -> Result<Transaction<'a>, Error> {
        let query = self.start_sql();

        // This is done as `Future` created by this method can be dropped after
        // `RequestMessages` is synchronously send to the `Connection` by
        // `batch_execute()`, but before `Responses` is asynchronously polled to
        // completion. In that case `Transaction` won't be created and thus
        // won't be rolled back.
        {
            let mut cleaner = RollbackIfNotDone {
                client: self.client,
                done: false,
            };
            self.client.batch_execute(&query).await?;
            cleaner.done = true;
        }

        Ok(Transaction::new(self.client))
    }

    /// Begins the transaction and runs `sql` (one or more statements, the simple query protocol) in
    /// the same request as its `START TRANSACTION`. Returns the transaction and the messages `sql`
    /// produced, as `Client::simple_query(sql)` would return them (START's own `CommandComplete` is
    /// not among them).
    ///
    /// An empty `sql` sends `START TRANSACTION; ` and returns no messages (the server sends no
    /// empty query response for the empty statement after a semicolon; the test
    /// `transaction_start_with_empty_sql`).
    ///
    /// `sql` must not end the transaction: a `COMMIT` or `ROLLBACK` in it leaves a `Transaction`
    /// that takes itself to be open when the session is not in one.
    ///
    /// If the request fails (any statement in it), the transaction is rolled back and the
    /// ROLLBACK's answer awaited before the error is returned, so the session is idle and not in a
    /// failed transaction block (the test `transaction_start_with_failed_batch_rolls_back`, in
    /// `postgres`); the ROLLBACK is skipped when the connection is closed (the test
    /// `transaction_start_with_on_a_closed_connection`). The error returned is the request's own,
    /// whatever the ROLLBACK answered. If the future is dropped while the request is in flight, a
    /// ROLLBACK is queued, as for `start` (the test `transaction_start_with_future_cancellation`).
    ///
    /// The transaction will roll back by default - use the `commit` method to commit it.
    ///
    /// # Warning
    ///
    /// As with `Client::simple_query`, `sql` takes no parameters. Prepared statements should be
    /// used for any query which contains user-specified data. Do not form `sql` by string
    /// concatenation of such data!
    pub async fn start_with(
        self,
        sql: &str,
    ) -> Result<(Transaction<'a>, Vec<SimpleQueryMessage>), Error> {
        let query = format!("{}; {sql}", self.start_sql());

        let result = {
            let mut cleaner = RollbackIfNotDone {
                client: self.client,
                done: false,
            };
            let result = match self.client.simple_query(&query).await {
                Ok(mut messages) => {
                    // START returns no rows, so its CommandComplete is the first message.
                    if let Some(SimpleQueryMessage::CommandComplete(_)) = messages.first() {
                        messages.remove(0);
                        Ok(messages)
                    } else {
                        Err(Error::unexpected_message())
                    }
                }
                Err(e) => Err(e),
            };
            // The ROLLBACK below is written in the same poll that sets `done`, so a future dropped
            // after this point leaves no transaction open
            // (`transaction_start_with_future_cancellation`, with a failing batch).
            cleaner.done = true;
            if result.is_err() && !self.client.is_closed() {
                let _ = self.client.batch_execute("ROLLBACK").await;
            }
            result
        };

        let messages = result?;
        Ok((Transaction::new(self.client), messages))
    }

    /// The `START TRANSACTION` statement with the builder's options.
    fn start_sql(&self) -> String {
        let mut query = "START TRANSACTION".to_string();
        let mut first = true;

        if let Some(level) = self.isolation_level {
            first = false;

            query.push_str(" ISOLATION LEVEL ");
            let level = match level {
                IsolationLevel::ReadUncommitted => "READ UNCOMMITTED",
                IsolationLevel::ReadCommitted => "READ COMMITTED",
                IsolationLevel::RepeatableRead => "REPEATABLE READ",
                IsolationLevel::Serializable => "SERIALIZABLE",
            };
            query.push_str(level);
        }

        if let Some(read_only) = self.read_only {
            if !first {
                query.push(',');
            }
            first = false;

            let s = if read_only {
                " READ ONLY"
            } else {
                " READ WRITE"
            };
            query.push_str(s);
        }

        if let Some(deferrable) = self.deferrable {
            if !first {
                query.push(',');
            }

            let s = if deferrable {
                " DEFERRABLE"
            } else {
                " NOT DEFERRABLE"
            };
            query.push_str(s);
        }

        query
    }
}

/// Queues a ROLLBACK when dropped before `done` is set: a start whose future is dropped after its
/// request was sent leaves no transaction open (the tests `transaction_future_cancellation` for
/// `start` and `transaction_start_with_future_cancellation` for `start_with`).
struct RollbackIfNotDone<'me> {
    client: &'me Client,
    done: bool,
}

impl Drop for RollbackIfNotDone<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }

        self.client.__private_api_rollback(None);
    }
}
