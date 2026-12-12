use crate::connection::ConnectionRef;
use crate::{Error, IsolationLevel, Transaction};
use tokio_postgres::SimpleQueryMessage;

/// A builder for database transactions.
pub struct TransactionBuilder<'a> {
    connection: ConnectionRef<'a>,
    builder: tokio_postgres::TransactionBuilder<'a>,
}

impl<'a> TransactionBuilder<'a> {
    pub(crate) fn new(
        connection: ConnectionRef<'a>,
        builder: tokio_postgres::TransactionBuilder<'a>,
    ) -> TransactionBuilder<'a> {
        TransactionBuilder {
            connection,
            builder,
        }
    }

    /// Sets the isolation level of the transaction.
    pub fn isolation_level(mut self, isolation_level: IsolationLevel) -> Self {
        self.builder = self.builder.isolation_level(isolation_level);
        self
    }

    /// Sets the access mode of the transaction.
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.builder = self.builder.read_only(read_only);
        self
    }

    /// Sets the deferrability of the transaction.
    ///
    /// If the transaction is also serializable and read only, creation of the transaction may block, but when it
    /// completes the transaction is able to run with less overhead and a guarantee that it will not be aborted due to
    /// serialization failure.
    pub fn deferrable(mut self, deferrable: bool) -> Self {
        self.builder = self.builder.deferrable(deferrable);
        self
    }

    /// Begins the transaction.
    ///
    /// The transaction will roll back by default - use the `commit` method to commit it.
    pub fn start(mut self) -> Result<Transaction<'a>, Error> {
        let transaction = self.connection.block_on(self.builder.start())?;
        Ok(Transaction::new(self.connection, transaction))
    }

    /// Begins the transaction and runs `sql` in the same request as its `START TRANSACTION`.
    ///
    /// Like `tokio_postgres::TransactionBuilder::start_with`: on an error the ROLLBACK has been
    /// sent and answered before this returns, so the session is idle
    /// (`transaction_start_with_failed_batch_rolls_back`). `sql` must not end the transaction (a
    /// `COMMIT` or `ROLLBACK` in it leaves a `Transaction` that takes itself to be open).
    ///
    /// # Warning
    ///
    /// As with `Client::simple_query`, `sql` takes no parameters. Prepared statements should be
    /// used for any query which contains user-specified data. Do not form `sql` by string
    /// concatenation of such data!
    pub fn start_with(
        mut self,
        sql: &str,
    ) -> Result<(Transaction<'a>, Vec<SimpleQueryMessage>), Error> {
        let (transaction, messages) = self.connection.block_on(self.builder.start_with(sql))?;
        Ok((Transaction::new(self.connection, transaction), messages))
    }
}
