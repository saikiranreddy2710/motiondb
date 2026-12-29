//! Bounded, atomic PostgreSQL COPY over the client connection.
use motion_sql::parser::{
    Expr, InsertSource, InsertStatement, Literal, Parser, Statement, TableRef,
};
use pgwire::api::copy::CopyHandler;
use pgwire::api::results::CopyResponse;
use pgwire::messages::copy::{CopyData, CopyDone, CopyFail};
use sqlparser::ast::{
    self, CopyLegacyCsvOption, CopyLegacyOption, CopyOption, CopySource, CopyTarget,
};

use super::*;
use futures::SinkExt;

const LIMIT: usize = 16 * 1024 * 1024;

pub(super) struct Import {
    sql: String,
    table: String,
    columns: Vec<String>,
    types: Vec<DataType>,
    csv: bool,
    binary: bool,
    header: bool,
    delimiter: char,
    null: String,
    data: Vec<u8>,
}

impl PgWireQueryHandler {
    pub(super) async fn start_copy<C>(
        &self,
        client: &mut C,
        sql: &str,
    ) -> PgWireResult<Response<'_>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let (import, to) = self.parse_copy(sql)?;
        let count = import.columns.len();
        let response = CopyResponse::new(
            import.binary as i8,
            count,
            vec![import.binary as i16; count],
        );
        if !to {
            *self.copy.lock() = Some(import);
            return Ok(Response::CopyIn(response));
        }
        use motion_sql::parser::{ColumnRef, FromItem, SelectItem, SelectStatement};
        let mut select = SelectStatement::new();
        select
            .from
            .push(FromItem::Table(TableRef::new(&import.table)));
        select.columns = import
            .columns
            .iter()
            .map(|col| SelectItem::new(Expr::Column(ColumnRef::new(col))))
            .collect();
        let result = self
            .execute_bound(Statement::Select(select), sql.into())
            .await?;
        let query = result
            .as_query()
            .ok_or_else(|| pg_error("COPY expected rows"))?;
        pgwire::api::copy::send_copy_out_response(client, response).await?;
        // PostgreSQL sends the signature in the same CopyData frame as the
        // first tuple (or the trailer for an empty table).
        let mut prefix = if import.binary {
            HEADER.to_vec()
        } else {
            vec![]
        };
        if import.header {
            let header = import.line(import.columns.iter().cloned().map(Some));
            client
                .feed(PgWireBackendMessage::CopyData(CopyData::new(header.into())))
                .await?;
        }
        for batch in &query.batches {
            for row in batch.rows() {
                let data = if import.binary {
                    binary_row(&import.types, &row, std::mem::take(&mut prefix))?
                } else {
                    import
                        .line(row.iter().map(Value::to_string_value))
                        .into_bytes()
                };
                client
                    .feed(PgWireBackendMessage::CopyData(CopyData::new(data.into())))
                    .await?;
            }
        }
        if import.binary {
            prefix.extend_from_slice(b"\xff\xff");
            client
                .feed(PgWireBackendMessage::CopyData(CopyData::new(prefix.into())))
                .await?;
        }
        client
            .feed(PgWireBackendMessage::CopyDone(CopyDone::default()))
            .await?;
        Ok(Response::Execution(
            Tag::new("COPY").with_rows(query.total_rows as usize),
        ))
    }

    fn parse_copy(&self, sql: &str) -> PgWireResult<(Import, bool)> {
        let ast::Statement::Copy {
            source:
                CopySource::Table {
                    table_name,
                    columns,
                },
            to,
            target,
            options,
            legacy_options,
            ..
        } = Parser::template(&format!("{};", sql.trim_end_matches(';'))).map_err(pg_error)?
        else {
            return Err(pg_error("expected COPY table FROM STDIN or TO STDOUT"));
        };
        if !matches!(
            (to, target),
            (false, CopyTarget::Stdin) | (true, CopyTarget::Stdout)
        ) {
            return Err(pg_error("only STDIN and STDOUT are supported"));
        }
        if table_name.0.len() != 1 {
            return Err(pg_error("expected a local table"));
        }
        let table = table_name.0[0].value.clone();
        let session = self.lease.session.read().unwrap();
        let info = session
            .storage_ref()
            .get_table_info(&table)
            .ok_or_else(|| pg_error("unknown COPY table"))?;
        let columns: Vec<_> = if columns.is_empty() {
            info.schema
                .fields()
                .iter()
                .map(|f| f.name().to_owned())
                .collect()
        } else {
            columns.into_iter().map(|c| c.value).collect()
        };
        let mut types = Vec::new();
        for (i, col) in columns.iter().enumerate() {
            if columns[..i].contains(col) {
                return Err(pg_error("duplicate COPY column"));
            }
            let j = info
                .schema
                .index_of(col)
                .ok_or_else(|| pg_error(format!("unknown COPY column {col}")))?;
            types.push(info.schema.fields()[j].data_type.clone());
        }
        let (mut csv, mut header, mut delimiter, mut null) = (false, false, None, None);
        let mut binary = false;
        for option in options {
            match option {
                CopyOption::Format(name) if name.value.eq_ignore_ascii_case("csv") => csv = true,
                CopyOption::Format(name) if name.value.eq_ignore_ascii_case("text") => csv = false,
                CopyOption::Format(name) if name.value.eq_ignore_ascii_case("binary") => {
                    binary = true
                }
                CopyOption::Header(h) => header = h,
                CopyOption::Delimiter(d) => delimiter = Some(d),
                CopyOption::Null(n) => null = Some(n),
                _ => return Err(pg_error("unsupported COPY option")),
            }
        }
        for opt in legacy_options {
            match opt {
                CopyLegacyOption::Csv(opts) => {
                    csv = true;
                    for opt in opts {
                        if !matches!(opt, CopyLegacyCsvOption::Header) {
                            return Err(pg_error("unsupported CSV option"));
                        }
                        header = true;
                    }
                }
                CopyLegacyOption::Delimiter(d) => delimiter = Some(d),
                CopyLegacyOption::Null(n) => null = Some(n),
                CopyLegacyOption::Binary => binary = true,
            }
        }
        if binary {
            if csv || header || delimiter.is_some() || null.is_some() {
                return Err(pg_error("text options invalid for binary COPY"));
            }
            for ty in &types {
                if !matches!(
                    ty,
                    DataType::Boolean
                        | DataType::SmallInt
                        | DataType::Int
                        | DataType::BigInt
                        | DataType::Float
                        | DataType::Double
                        | DataType::Text
                        | DataType::Char(_)
                        | DataType::Varchar(_)
                        | DataType::Blob
                        | DataType::Json
                        | DataType::Jsonb
                ) {
                    return Err(pg_error(format!("unsupported binary COPY type {ty}")));
                }
            }
        }
        let delimiter = delimiter.unwrap_or(if csv { ',' } else { '\t' });
        if matches!(delimiter, '\n' | '\r' | '\0') || (csv && delimiter == '"') {
            return Err(pg_error("invalid COPY delimiter"));
        }
        Ok((
            Import {
                sql: sql.to_owned(),
                table,
                columns,
                types,
                csv,
                binary,
                header,
                delimiter,
                null: null.unwrap_or_else(|| if csv { String::new() } else { "\\N".into() }),
                data: Vec::new(),
            },
            to,
        ))
    }
}

impl Import {
    fn line(&self, fields: impl Iterator<Item = Option<String>>) -> String {
        let mut out = String::new();
        for (i, field) in fields.enumerate() {
            if i > 0 {
                out.push(self.delimiter);
            }
            let Some(text) = field else {
                out.push_str(&self.null);
                continue;
            };
            if self.csv {
                if text == self.null || text.contains([self.delimiter, '\n', '\r', '"']) {
                    out.push('"');
                    out.push_str(&text.replace('"', "\"\""));
                    out.push('"');
                } else {
                    out.push_str(&text);
                }
            } else {
                for c in text.chars() {
                    match c {
                        '\n' => out.push_str("\\n"),
                        '\r' => out.push_str("\\r"),
                        '\t' => out.push_str("\\t"),
                        '\\' => out.push_str("\\\\"),
                        _ => {
                            if c == self.delimiter {
                                out.push('\\');
                            }
                            out.push(c);
                        }
                    }
                }
            }
        }
        out.push('\n');
        out
    }
    fn records(&self) -> PgWireResult<Vec<Vec<Expr>>> {
        if self.binary {
            return binary_records(&self.types, &self.data);
        }
        let mut input = std::str::from_utf8(&self.data)
            .map_err(pg_error)?
            .chars()
            .peekable();
        let mut rows = Vec::new();
        let mut header = self.header;
        while input.peek().is_some() {
            let mut row = Vec::new();
            loop {
                let mut field = String::new();
                let quoted = self.csv && input.peek() == Some(&'"');
                if quoted {
                    input.next();
                    loop {
                        match input.next() {
                            Some('"') if input.peek() == Some(&'"') => {
                                field.push('"');
                                input.next();
                            }
                            Some('"') => break,
                            Some(c) => field.push(c),
                            None => return Err(pg_error("unterminated CSV field")),
                        }
                    }
                } else {
                    while let Some(&ch) = input.peek() {
                        if ch == self.delimiter || matches!(ch, '\r' | '\n') {
                            break;
                        }
                        if self.csv && ch == '"' {
                            return Err(pg_error("unexpected CSV quote"));
                        }
                        field.push(input.next().unwrap());
                        if !self.csv && ch == '\\' {
                            field.push(
                                input
                                    .next()
                                    .ok_or_else(|| pg_error("incomplete COPY escape"))?,
                            );
                        }
                    }
                }
                let ty = self
                    .types
                    .get(row.len())
                    .ok_or_else(|| pg_error("too many COPY fields"))?;
                let literal = if header || (!quoted && field == self.null) {
                    Literal::Null
                } else {
                    if !self.csv {
                        field = unescape(&field)?;
                    }
                    match ty {
                        DataType::TinyInt => {
                            Literal::Integer(field.parse::<i8>().map_err(pg_error)? as i64)
                        }
                        DataType::SmallInt => {
                            Literal::Integer(field.parse::<i16>().map_err(pg_error)? as i64)
                        }
                        DataType::Int => {
                            Literal::Integer(field.parse::<i32>().map_err(pg_error)? as i64)
                        }
                        DataType::BigInt => Literal::Integer(field.parse().map_err(pg_error)?),
                        DataType::Float | DataType::Double => {
                            Literal::Float(field.parse().map_err(pg_error)?)
                        }
                        DataType::Boolean => {
                            Literal::Boolean(match field.to_ascii_lowercase().as_str() {
                                "true" | "t" | "1" => true,
                                "false" | "f" | "0" => false,
                                _ => return Err(pg_error("invalid COPY boolean")),
                            })
                        }
                        DataType::Text
                        | DataType::Varchar(_)
                        | DataType::Char(_)
                        | DataType::Json
                        | DataType::Jsonb
                        | DataType::Uuid
                        | DataType::Vector(_) => Literal::String(field),
                        _ => return Err(pg_error(format!("unsupported COPY column type {ty}"))),
                    }
                };
                row.push(Expr::Literal(literal));
                match input.next() {
                    Some(c) if c == self.delimiter => continue,
                    Some('\r') => {
                        if input.peek() == Some(&'\n') {
                            input.next();
                        }
                        break;
                    }
                    Some('\n') | None => break,
                    _ => return Err(pg_error("expected CSV field separator")),
                }
            }
            if row.len() != self.columns.len() {
                return Err(pg_error("missing COPY fields"));
            }
            if header {
                header = false;
            } else {
                rows.push(row);
            }
            if rows.len() > 100_000 {
                return Err(pg_error("COPY exceeds 100000 rows"));
            }
        }
        Ok(rows)
    }
}

const HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

fn take<'a>(data: &mut &'a [u8], n: usize) -> PgWireResult<&'a [u8]> {
    let (field, rest) = data
        .split_at_checked(n)
        .ok_or_else(|| pg_error("truncated binary COPY"))?;
    *data = rest;
    Ok(field)
}

fn binary_records(types: &[DataType], mut data: &[u8]) -> PgWireResult<Vec<Vec<Expr>>> {
    if take(&mut data, HEADER.len())? != HEADER {
        return Err(pg_error("invalid or unsupported binary COPY header"));
    }
    let mut rows = Vec::new();
    loop {
        let count = i16::from_be_bytes(take(&mut data, 2)?.try_into().unwrap());
        if count == -1 && data.is_empty() {
            return Ok(rows);
        }
        if count as usize != types.len() {
            return Err(pg_error("invalid binary COPY column count"));
        }
        if rows.len() >= 100_000 {
            return Err(pg_error("COPY exceeds 100000 rows"));
        }
        let mut row = Vec::new();
        for ty in types {
            let size = i32::from_be_bytes(take(&mut data, 4)?.try_into().unwrap());
            if size == -1 {
                row.push(Expr::Literal(Literal::Null));
                continue;
            }
            let bytes = take(&mut data, size as usize)?;
            macro_rules! number {
                ($t:ty) => {
                    <$t>::from_be_bytes(
                        bytes
                            .try_into()
                            .map_err(|_| pg_error("invalid binary field length"))?,
                    )
                };
            }
            let value = match ty {
                DataType::Boolean => match bytes {
                    [0] => Literal::Boolean(false),
                    [1] => Literal::Boolean(true),
                    _ => return Err(pg_error("invalid binary boolean")),
                },
                DataType::SmallInt => Literal::Integer(number!(i16) as i64),
                DataType::Int => Literal::Integer(number!(i32) as i64),
                DataType::BigInt => Literal::Integer(number!(i64)),
                DataType::Float => Literal::Float(number!(f32) as f64),
                DataType::Double => Literal::Float(number!(f64)),
                DataType::Blob => Literal::Blob(bytes.to_vec()),
                _ => {
                    let text = if matches!(ty, DataType::Jsonb) {
                        bytes
                            .strip_prefix(&[1])
                            .ok_or_else(|| pg_error("invalid JSONB version"))?
                    } else {
                        bytes
                    };
                    Literal::String(std::str::from_utf8(text).map_err(pg_error)?.into())
                }
            };
            row.push(Expr::Literal(value));
        }
        rows.push(row);
    }
}

fn binary_row(
    types: &[DataType],
    row: &motion_sql::executor::Row,
    mut out: Vec<u8>,
) -> PgWireResult<Vec<u8>> {
    use bytes::BufMut;
    out.put_i16(types.len() as i16);
    for (ty, value) in types.iter().zip(row.iter()) {
        if value.is_null() {
            out.put_i32(-1);
            continue;
        }
        let offset = out.len();
        out.put_i32(0);
        let bad = || pg_error(format!("cannot encode {ty}"));
        match ty {
            DataType::Boolean => out.put_u8(value.to_bool().ok_or_else(bad)? as u8),
            DataType::SmallInt => out.put_i16(
                value
                    .to_i64()
                    .ok_or_else(bad)?
                    .try_into()
                    .map_err(pg_error)?,
            ),
            DataType::Int => out.put_i32(
                value
                    .to_i64()
                    .ok_or_else(bad)?
                    .try_into()
                    .map_err(pg_error)?,
            ),
            DataType::BigInt => out.put_i64(value.to_i64().ok_or_else(bad)?),
            DataType::Float => out.put_f32(value.to_f64().ok_or_else(bad)? as f32),
            DataType::Double => out.put_f64(value.to_f64().ok_or_else(bad)?),
            DataType::Blob => {
                if let Value::Bytes(bytes) = value {
                    out.extend_from_slice(bytes);
                } else {
                    return Err(bad());
                }
            }
            _ => {
                if matches!(ty, DataType::Jsonb) {
                    out.put_u8(1);
                }
                out.extend_from_slice(value.to_string_value().ok_or_else(bad)?.as_bytes());
            }
        }
        let length = (out.len() - offset - 4) as i32;
        out[offset..offset + 4].copy_from_slice(&length.to_be_bytes());
    }
    Ok(out)
}

fn unescape(text: &str) -> PgWireResult<String> {
    let mut chars = text.chars();
    let mut out = String::new();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        out.push(
            match chars
                .next()
                .ok_or_else(|| pg_error("invalid COPY escape"))?
            {
                't' => '\t',
                'n' => '\n',
                'r' => '\r',
                'b' => '\x08',
                'f' => '\x0c',
                'v' => '\x0b',
                c if c.is_ascii_digit() || c == 'x' => {
                    return Err(pg_error("numeric COPY escape unsupported"))
                }
                c => c,
            },
        );
    }
    Ok(out)
}

#[async_trait]
impl CopyHandler for PgWireQueryHandler {
    async fn on_copy_data<C>(&self, _client: &mut C, data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let mut state = self.copy.lock();
        let import = state.as_mut().ok_or_else(|| pg_error("COPY not started"))?;
        if data.data.len() > LIMIT - import.data.len() {
            *state = None;
            return Err(pg_error("COPY exceeds 16 MiB"));
        }
        import.data.extend_from_slice(&data.data);
        Ok(())
    }

    async fn on_copy_fail<C>(&self, _client: &mut C, fail: CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.copy.lock().take();
        pg_error(fail.message)
    }

    async fn on_copy_done<C>(&self, client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let import = self
            .copy
            .lock()
            .take()
            .ok_or_else(|| pg_error("COPY not started"))?;
        let rows = import.records()?;
        let stmt = Statement::Insert(InsertStatement {
            table: TableRef::new(import.table),
            columns: import.columns,
            values: InsertSource::Values(rows),
            on_conflict: None,
            returning: vec![],
        });
        let result = self.execute_bound(stmt, import.sql).await?;
        client.set_state(pgwire::api::PgWireConnectionState::ReadyForQuery);
        pgwire::api::query::send_execution_response(
            client,
            Tag::new("COPY").with_rows(result.rows_affected().unwrap_or(0) as usize),
        )
        .await
    }
}
