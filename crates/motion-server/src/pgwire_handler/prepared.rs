//! Cache parsed statements per socket. Parameters replace AST nodes, never SQL text.
use std::collections::VecDeque;
use std::ops::ControlFlow;
use std::sync::RwLock;

use motion_sql::logical::{build_plan, MemoryCatalog, TableMeta};
use motion_sql::parser::{Parser, Statement};
use sqlparser::ast::{self, visit_expressions, visit_expressions_mut, Expr, Value as Literal};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::tokenizer::{Token, Tokenizer};

use super::*;
use crate::database::Session;

pub(super) fn split_sql(sql: &str) -> PgWireResult<Vec<&str>> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize_with_location()
        .map_err(pg_error)?;
    let mut statements = Vec::new();
    let mut start = 0;
    let mut nonempty = false;
    let mut line = 1;
    let mut line_start = 0;
    for token in tokens {
        match token.token {
            Token::Whitespace(_) => (),
            Token::SemiColon => {
                while line < token.location.line {
                    line_start += sql[line_start..]
                        .find('\n')
                        .ok_or_else(|| pg_error("invalid SQL location"))?
                        + 1;
                    line += 1;
                }
                let end = line_start
                    + sql[line_start..]
                        .char_indices()
                        .nth(token.location.column as usize - 1)
                        .ok_or_else(|| pg_error("invalid statement boundary"))?
                        .0;
                if nonempty {
                    statements.push(sql[start..end].trim());
                }
                start = end + 1;
                nonempty = false;
            }
            _ => nonempty = true,
        }
    }
    if nonempty {
        statements.push(sql[start..].trim());
    }
    if statements.len() > 1
        && statements
            .iter()
            .any(|s| s.to_ascii_lowercase().starts_with("copy "))
    {
        return Err(pg_error("issue COPY as a standalone statement"));
    }
    Ok(statements)
}

/// Extended-protocol template retained by pgwire for named statements.
#[derive(Clone, Debug)]
pub struct Prepared {
    pub(super) sql: String,
    pub(super) types: Vec<Type>,
    declared: Vec<Type>,
    ast: Option<Arc<ast::Statement>>,
}

/// Bounded per-connection parse cache, including unnamed statements.
pub struct PreparedCache {
    session: Arc<RwLock<Session>>,
    entries: Mutex<VecDeque<Prepared>>,
}

fn parameter(expr: &Expr) -> Option<usize> {
    let Expr::Value(Literal::Placeholder(s)) = expr else {
        return None;
    };
    s.strip_prefix('$')?.parse::<usize>().ok()?.checked_sub(1)
}

impl PreparedCache {
    pub(super) fn new(session: Arc<RwLock<Session>>) -> Self {
        Self {
            session,
            entries: Mutex::new(VecDeque::new()),
        }
    }

    pub(super) fn describe(&self, p: &Prepared, format: &Format) -> PgWireResult<Vec<FieldInfo>> {
        if p.passthrough() {
            return Ok(vec![]);
        }
        let args = p
            .types
            .iter()
            .map(|t| match *t {
                Type::BOOL => Literal::Boolean(false),
                Type::INT2 | Type::INT4 | Type::INT8 => Literal::Number("0".into(), false),
                Type::FLOAT4 | Type::FLOAT8 => Literal::Number("0.0".into(), false),
                _ => Literal::SingleQuotedString(String::new()),
            })
            .collect::<Vec<_>>();
        let (stmt, _) = p.apply(&args)?;
        if !matches!(stmt, Statement::Select(_) | Statement::SetOperation { .. }) {
            return Ok(vec![]);
        }
        let storage = self.session.read().unwrap().storage_ref();
        let mut catalog = MemoryCatalog::new();
        for name in storage.list_tables() {
            if let Some(info) = storage.get_table_info(&name) {
                catalog.add_table(TableMeta::new(name, (*info.schema).clone()));
            }
        }
        catalog.add_table(crate::database::statements::metadata());
        let plan = build_plan(&stmt, &catalog).map_err(pg_error)?;
        check_formats(format, plan.schema().fields().len())?;
        Ok(plan
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                FieldInfo::new(
                    f.name().into(),
                    None,
                    None,
                    datatype_to_pg(&f.data_type),
                    format.format_for(i),
                )
            })
            .collect())
    }
}

pub(super) fn check_formats(format: &Format, n: usize) -> PgWireResult<()> {
    if matches!(format,Format::Individual(v) if v.len()!=n) {
        return Err(pg_error("incorrect format count"));
    }
    Ok(())
}

#[async_trait]
impl QueryParser for PreparedCache {
    type Statement = Prepared;

    async fn parse_sql(&self, sql: &str, declared: &[Type]) -> PgWireResult<Prepared> {
        let mut entries = self.entries.lock();
        if let Some(i) = entries
            .iter()
            .position(|p| p.sql == sql && p.declared == declared)
        {
            let entry = entries.remove(i).unwrap();
            entries.push_front(entry.clone());
            return Ok(entry);
        }
        let command = sql
            .trim_end()
            .trim_end_matches(';')
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
        let mut types = declared.to_vec();
        let ast = if matches!(
            command.as_str(),
            "" | "copy" | "set" | "show" | "discard" | "deallocate" | "vacuum" | "analyze"
        ) {
            None
        } else {
            let ast = Parser::template(sql).map_err(pg_error)?;
            let storage = self.session.read().unwrap().storage_ref();
            let mut tables = Vec::new();
            let _: ControlFlow<()> = ast::visit_relations(&ast, |name| {
                if let Some(t) = storage.get_table_info(&name.0.last().unwrap().value) {
                    tables.push(t);
                }
                ControlFlow::Continue(())
            });
            let mut inferred = std::collections::HashMap::new();
            let mut count = 0;
            let _: ControlFlow<()> = visit_expressions(&ast, |e| {
                if let Some(i) = parameter(e) {
                    count = count.max(i + 1);
                }
                match e {
                    Expr::Cast {
                        expr, data_type, ..
                    } => {
                        if let (Some(i), Ok(dt)) =
                            (parameter(expr), DataType::from_sql_ast(data_type))
                        {
                            inferred.insert(i, datatype_to_pg(&dt));
                        }
                    }
                    Expr::BinaryOp { left, right, .. } => {
                        for (col, param) in [(left, right), (right, left)] {
                            if let (Expr::Identifier(name), Some(i)) = (&**col, parameter(param)) {
                                for t in &tables {
                                    if let Some(j) = t.schema.index_of(&name.value) {
                                        inferred.insert(
                                            i,
                                            datatype_to_pg(&t.schema.fields()[j].data_type),
                                        );
                                    }
                                }
                            }
                        }
                    }
                    _ => (),
                }
                ControlFlow::Continue(())
            });
            if let ast::Statement::Insert {
                columns,
                source: Some(query),
                ..
            } = &ast
            {
                if let (Some(t), ast::SetExpr::Values(values)) = (tables.first(), &*query.body) {
                    for row in &values.rows {
                        for (j, e) in row.iter().enumerate() {
                            let col = columns
                                .get(j)
                                .and_then(|c| t.schema.index_of(&c.value))
                                .unwrap_or(j);
                            if let (Some(i), Some(field)) = (parameter(e), t.schema.field(col)) {
                                inferred.insert(i, datatype_to_pg(&field.data_type));
                            }
                        }
                    }
                }
            }
            if count > 32767 || declared.len() > count {
                return Err(pg_error("invalid parameter count"));
            }
            types.resize(count, Type::UNKNOWN);
            for (i, t) in types.iter_mut().enumerate() {
                if *t == Type::UNKNOWN {
                    *t = inferred.remove(&i).unwrap_or(Type::TEXT);
                }
            }
            Some(Arc::new(ast))
        };
        let entry = Prepared {
            sql: sql.to_owned(),
            types,
            declared: declared.to_vec(),
            ast,
        };
        entries.push_front(entry.clone());
        entries.truncate(100);
        Ok(entry)
    }
}

impl Prepared {
    pub(super) fn passthrough(&self) -> bool {
        self.ast.is_none()
    }

    fn apply(&self, args: &[Literal]) -> PgWireResult<(Statement, String)> {
        let mut ast = self
            .ast
            .as_deref()
            .ok_or_else(|| pg_error("no template"))?
            .clone();
        let result = visit_expressions_mut(&mut ast, |e| {
            if matches!(e, Expr::Value(Literal::Placeholder(_))) {
                let Some(value) = parameter(e).and_then(|i| args.get(i)) else {
                    return ControlFlow::Break(());
                };
                *e = Expr::Value(value.clone());
            }
            ControlFlow::Continue(())
        });
        if result.is_break() {
            return Err(pg_error("invalid parameter reference"));
        }
        let key = ast.to_string();
        Ok((Statement::from_sql_ast(ast).map_err(pg_error)?, key))
    }

    pub(super) fn bind(&self, portal: &Portal<Self>) -> PgWireResult<(Statement, String)> {
        if portal.parameters.len() != self.types.len() {
            return Err(pg_error("parameter count mismatch"));
        }
        check_formats(&portal.parameter_format, self.types.len())?;
        let args = portal
            .parameters
            .iter()
            .zip(&self.types)
            .enumerate()
            .map(|(i, (bytes, ty))| {
                let Some(data) = bytes else {
                    return Ok(Literal::Null);
                };
                decode(data, ty, portal.parameter_format.is_binary(i))
            })
            .collect::<PgWireResult<Vec<_>>>()?;
        self.apply(&args)
    }
}

fn decode(bytes: &[u8], ty: &Type, binary: bool) -> PgWireResult<Literal> {
    macro_rules! number {
        ($t:ty) => {{
            let value = if binary {
                <$t>::from_be_bytes(
                    bytes
                        .try_into()
                        .map_err(|_| pg_error("invalid binary length"))?,
                )
            } else {
                std::str::from_utf8(bytes)
                    .map_err(pg_error)?
                    .parse::<$t>()
                    .map_err(pg_error)?
            };
            Literal::Number(value.to_string(), false)
        }};
    }
    Ok(match *ty {
        Type::INT2 => number!(i16),
        Type::INT4 => number!(i32),
        Type::INT8 => number!(i64),
        Type::FLOAT4 => number!(f32),
        Type::FLOAT8 => number!(f64),
        Type::BOOL => Literal::Boolean(match bytes {
            [1] | b"t" | b"true" | b"1" => true,
            [0] | b"f" | b"false" | b"0" => false,
            _ => return Err(pg_error("invalid boolean")),
        }),
        Type::TEXT | Type::VARCHAR | Type::UNKNOWN => {
            Literal::SingleQuotedString(std::str::from_utf8(bytes).map_err(pg_error)?.into())
        }
        _ if !binary => {
            Literal::SingleQuotedString(std::str::from_utf8(bytes).map_err(pg_error)?.into())
        }
        _ => return Err(pg_error(format!("unsupported binary parameter {ty}"))),
    })
}
