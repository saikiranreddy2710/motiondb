//! PostgreSQL wire protocol handler for MotionDB.
//!
//! Implements `SimpleQueryHandler` from the `pgwire` crate, enabling
//! standard PostgreSQL clients (`psql`, drivers, ORMs) to connect.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use futures::sink::Sink;
use futures::stream;
use tracing::{debug, error};

use pgwire::api::auth::noop::NoopStartupHandler;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldInfo, QueryResponse,
    Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, PgWireHandlerFactory, Type};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::response::TransactionStatus;
use pgwire::messages::PgWireBackendMessage;

use motion_sql::executor::Value;
use motion_sql::parser::DataType;

use crate::connection::{Lease, SessionPool};
use crate::database::{Database, StatementResult};
use parking_lot::Mutex;

mod copy;
mod prepared;
use prepared::{Prepared, PreparedCache};

fn pg_error(message: impl std::fmt::Display) -> PgWireError {
    PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
        "ERROR".into(),
        "XX000".into(),
        message.to_string(),
    )))
}

// =========================================================================
// Type mapping
// =========================================================================

/// Maps MotionDB `DataType` to PostgreSQL `Type` OID.
fn datatype_to_pg(dt: &DataType) -> Type {
    match dt {
        DataType::Boolean => Type::BOOL,
        DataType::TinyInt => Type::INT2,
        DataType::SmallInt => Type::INT2,
        DataType::Int => Type::INT4,
        DataType::BigInt => Type::INT8,
        DataType::Float => Type::FLOAT4,
        DataType::Double => Type::FLOAT8,
        DataType::Decimal { .. } => Type::NUMERIC,
        DataType::Varchar(_) => Type::VARCHAR,
        DataType::Text => Type::TEXT,
        DataType::Blob => Type::BYTEA,
        DataType::Date => Type::DATE,
        DataType::Time => Type::TIME,
        DataType::Timestamp => Type::TIMESTAMP,
        _ => Type::TEXT,
    }
}

// =========================================================================
// Query Handler
// =========================================================================

/// MotionDB query handler for PostgreSQL wire protocol.
pub struct PgWireQueryHandler {
    lease: Lease,
    prepared: Arc<PreparedCache>,
    copy: Mutex<Option<copy::Import>>,
}

impl PgWireQueryHandler {
    /// Create a handler for a single socket with a private session.
    pub fn new(db: Arc<Database>) -> Self {
        Self::from_lease(SessionPool::single(db))
    }

    fn from_lease(lease: Lease) -> Self {
        Self {
            prepared: Arc::new(PreparedCache::new(lease.session.clone())),
            lease,
            copy: Mutex::new(None),
        }
    }

    /// Executes one SQL statement and returns a pgwire Response.
    async fn execute_one(&self, sql: &str) -> PgWireResult<Response<'_>> {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Ok(Response::EmptyQuery);
        }

        let session = self.lease.session.clone();
        let sql = trimmed.to_owned();
        let result = tokio::task::spawn_blocking(move || session.write().unwrap().execute(&sql))
            .await
            .map_err(pg_error)?;

        match result {
            Ok(stmt_result) => self.convert_result(&stmt_result, &Format::UnifiedText),
            Err(e) => Err(PgWireError::UserError(Box::new(
                pgwire::error::ErrorInfo::new(
                    "ERROR".to_owned(),
                    "XX000".to_owned(),
                    e.to_string(),
                ),
            ))),
        }
    }

    fn status(&self) -> TransactionStatus {
        if self.lease.session.read().unwrap().in_transaction() {
            TransactionStatus::Transaction
        } else {
            TransactionStatus::Idle
        }
    }

    async fn execute_bound(
        &self,
        stmt: motion_sql::parser::Statement,
        key: String,
    ) -> PgWireResult<StatementResult> {
        let session = self.lease.session.clone();
        tokio::task::spawn_blocking(move || session.write().unwrap().execute_bound(&stmt, &key))
            .await
            .map_err(pg_error)?
            .map_err(pg_error)
    }

    /// Converts a MotionDB StatementResult to a pgwire Response.
    fn convert_result(
        &self,
        result: &StatementResult,
        format: &Format,
    ) -> PgWireResult<Response<'_>> {
        match result {
            StatementResult::Query(exec_result) => {
                prepared::check_formats(format, exec_result.schema.fields().len())?;
                // Build column metadata
                let fields: Vec<FieldInfo> = exec_result
                    .schema
                    .fields()
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        let pg_type = datatype_to_pg(&f.data_type);
                        FieldInfo::new(
                            f.name().to_string(),
                            None,
                            None,
                            pg_type,
                            format.format_for(i),
                        )
                    })
                    .collect();
                let schema = Arc::new(fields);

                // Encode rows
                let rows = exec_result.rows();
                let mut encoded = Vec::with_capacity(rows.len());
                for row in &rows {
                    let mut enc = DataRowEncoder::new(schema.clone());
                    for (i, val) in row.iter().enumerate() {
                        if format.is_binary(i)
                            && !val.is_null()
                            && matches!(*schema[i].datatype(), Type::INT2 | Type::INT4 | Type::INT8)
                        {
                            let n = val
                                .to_i64()
                                .ok_or_else(|| pg_error("integer result expected"))?;
                            match *schema[i].datatype() {
                                Type::INT2 => {
                                    enc.encode_field(&i16::try_from(n).map_err(pg_error)?)?
                                }
                                Type::INT4 => {
                                    enc.encode_field(&i32::try_from(n).map_err(pg_error)?)?
                                }
                                _ => enc.encode_field(&n)?,
                            }
                        } else {
                            self.encode_value(&mut enc, val)?;
                        }
                    }
                    encoded.push(Ok(enc.finish()?));
                }

                Ok(Response::Query(QueryResponse::new(
                    schema,
                    stream::iter(encoded),
                )))
            }
            StatementResult::Insert { rows_affected } => Ok(Response::Execution(
                Tag::new("INSERT").with_rows(*rows_affected as usize),
            )),
            StatementResult::Update { rows_affected } => Ok(Response::Execution(
                Tag::new("UPDATE").with_rows(*rows_affected as usize),
            )),
            StatementResult::Delete { rows_affected } => Ok(Response::Execution(
                Tag::new("DELETE").with_rows(*rows_affected as usize),
            )),
            StatementResult::Ddl { command } => Ok(Response::Execution(Tag::new(command))),
            StatementResult::Transaction { command } => Ok(Response::Execution(Tag::new(command))),
            StatementResult::Empty => Ok(Response::EmptyQuery),
        }
    }

    /// Encodes a MotionDB Value into a pgwire column.
    fn encode_value(&self, enc: &mut DataRowEncoder, val: &Value) -> PgWireResult<()> {
        match val {
            Value::Null => enc.encode_field(&None::<&str>),
            Value::Boolean(b) => enc.encode_field(b),
            Value::TinyInt(i) => enc.encode_field(&(*i as i16)),
            Value::SmallInt(i) => enc.encode_field(i),
            Value::Int(i) => enc.encode_field(i),
            Value::BigInt(i) => enc.encode_field(i),
            Value::Float(f) => enc.encode_field(f),
            Value::Double(f) => enc.encode_field(f),
            Value::String(s) => enc.encode_field(&s.as_str()),
            Value::Bytes(b) => enc.encode_field(b),
            Value::Date(d) => enc.encode_field(&d.to_string().as_str()),
            Value::Time(t) => enc.encode_field(&t.to_string().as_str()),
            Value::Timestamp(ts) => enc.encode_field(&ts.to_string().as_str()),
            Value::Decimal { value, scale } => {
                let s = format_decimal(*value, *scale);
                enc.encode_field(&s.as_str())
            }
            Value::Vector(v) => {
                let s = format!("{:?}", v);
                enc.encode_field(&s.as_str())
            }
        }
    }
}

/// Formats a decimal value as a string.
fn format_decimal(value: i128, scale: u8) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let divisor = 10_i128.pow(scale as u32);
    let integer_part = value / divisor;
    let fractional_part = (value % divisor).abs();
    format!(
        "{}.{:0>width$}",
        integer_part,
        fractional_part,
        width = scale as usize
    )
}

#[async_trait]
impl SimpleQueryHandler for PgWireQueryHandler {
    async fn on_query<C>(
        &self,
        client: &mut C,
        query: pgwire::messages::simplequery::Query,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        use futures::SinkExt;
        use pgwire::api::{query, PgWireConnectionState};
        use pgwire::messages::response::EmptyQueryResponse;
        client.set_state(PgWireConnectionState::QueryInProgress);
        for response in SimpleQueryHandler::do_query(self, client, &query.query).await? {
            match response {
                Response::Query(rows) => query::send_query_response(client, rows, true).await?,
                Response::Execution(tag) => query::send_execution_response(client, tag).await?,
                Response::EmptyQuery => {
                    client
                        .feed(PgWireBackendMessage::EmptyQueryResponse(
                            EmptyQueryResponse::new(),
                        ))
                        .await?
                }
                Response::CopyIn(response) => {
                    pgwire::api::copy::send_copy_in_response(client, response).await?;
                    client.set_state(PgWireConnectionState::CopyInProgress(false));
                    return Ok(());
                }
                Response::Error(e) => return Err(PgWireError::UserError(e)),
                _ => return Err(pg_error("unsupported query response")),
            }
        }
        client.set_state(PgWireConnectionState::ReadyForQuery);
        query::send_ready_for_query(client, self.status()).await
    }

    async fn do_query<'a, 'b: 'a, C>(
        &'b self,
        client: &mut C,
        query: &'a str,
    ) -> PgWireResult<Vec<Response<'a>>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        debug!("pgwire query: {}", query);

        // Split multi-statement queries
        let statements = prepared::split_sql(query)?;

        if statements.is_empty() {
            return Ok(vec![Response::EmptyQuery]);
        }

        let mut responses = Vec::with_capacity(statements.len());
        for stmt in statements {
            if stmt
                .split_whitespace()
                .next()
                .is_some_and(|w| w.eq_ignore_ascii_case("copy"))
            {
                responses.push(self.start_copy(client, stmt).await?);
                continue;
            }
            match self.execute_one(stmt).await {
                Ok(resp) => responses.push(resp),
                Err(e) => {
                    error!("pgwire error: {}", e);
                    return Err(e);
                }
            }
        }

        Ok(responses)
    }
}

// =========================================================================
// Extended Query Handler (Parse/Bind/Describe/Execute/Sync)
// =========================================================================

#[async_trait]
impl ExtendedQueryHandler for PgWireQueryHandler {
    type Statement = Prepared;
    type QueryParser = PreparedCache;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.prepared.clone()
    }

    async fn on_sync<C>(
        &self,
        client: &mut C,
        _: pgwire::messages::extendedquery::Sync,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        pgwire::api::query::send_ready_for_query(client, self.status()).await
    }

    async fn do_query<'a, 'b: 'a, C>(
        &'b self,
        client: &mut C,
        portal: &'a Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response<'a>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let template = &portal.statement.statement;
        if template.passthrough() {
            if template
                .sql
                .split_whitespace()
                .next()
                .is_some_and(|w| w.eq_ignore_ascii_case("copy"))
            {
                return self.start_copy(client, &template.sql).await;
            }
            return self.execute_one(&template.sql).await;
        }
        let (stmt, key) = template.bind(portal)?;
        let result = self.execute_bound(stmt, key).await?;
        self.convert_result(&result, &portal.result_column_format)
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        target: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let fields = self
            .prepared
            .describe(&target.statement, &Format::UnifiedText)?;
        Ok(DescribeStatementResponse::new(
            target.statement.types.clone(),
            fields,
        ))
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        target: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        Ok(DescribePortalResponse::new(self.prepared.describe(
            &target.statement.statement,
            &target.result_column_format,
        )?))
    }
}

// =========================================================================
// Handler Factory
// =========================================================================

/// Factory providing handler instances for each pgwire connection.
pub struct MotionPgWireFactory {
    handler: Arc<PgWireQueryHandler>,
}

impl MotionPgWireFactory {
    /// Create a factory for one connection.
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            handler: Arc::new(PgWireQueryHandler::new(db)),
        }
    }

    /// Attach this connection to a checked-out session.
    pub fn from_lease(lease: Lease) -> Self {
        Self {
            handler: Arc::new(PgWireQueryHandler::from_lease(lease)),
        }
    }
}

impl PgWireHandlerFactory for MotionPgWireFactory {
    type StartupHandler = NoopStartupHandler;
    type SimpleQueryHandler = PgWireQueryHandler;
    type ExtendedQueryHandler = PgWireQueryHandler;
    type CopyHandler = PgWireQueryHandler;

    fn startup_handler(&self) -> Arc<Self::StartupHandler> {
        Arc::new(NoopStartupHandler)
    }

    fn simple_query_handler(&self) -> Arc<Self::SimpleQueryHandler> {
        self.handler.clone()
    }

    fn extended_query_handler(&self) -> Arc<Self::ExtendedQueryHandler> {
        self.handler.clone()
    }

    fn copy_handler(&self) -> Arc<Self::CopyHandler> {
        self.handler.clone()
    }
}
