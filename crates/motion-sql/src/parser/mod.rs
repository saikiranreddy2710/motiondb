//! SQL Parser for MotionDB.
//!
//! This module provides SQL parsing capabilities using the `sqlparser` crate
//! and transforms the AST into MotionDB's internal representation.
//!
//! # Supported SQL
//!
//! - SELECT queries with WHERE, GROUP BY, HAVING, ORDER BY, LIMIT
//! - INSERT, UPDATE, DELETE statements
//! - CREATE TABLE, DROP TABLE, ALTER TABLE
//! - CREATE INDEX, DROP INDEX
//! - Transaction control (BEGIN, COMMIT, ROLLBACK)
//! - Common Table Expressions (WITH)
//!
//! # Usage
//!
//! ```
//! use motion_sql::parser::{Parser, Statement};
//!
//! let sql = "SELECT id, name FROM users WHERE age > 18";
//! let statements = Parser::parse(sql).unwrap();
//! ```

use std::fmt;

use serde::{Deserialize, Serialize};
use sqlparser::ast::{self, JsonOperator};
use sqlparser::dialect::{Dialect, PostgreSqlDialect};
use sqlparser::parser::{Parser as SqlParser, ParserError};
use sqlparser::tokenizer::Token;
use thiserror::Error;

mod expr;
mod statement;
mod types;

pub use expr::*;
pub use statement::*;
pub use types::*;

// sqlparser 0.43 consumes the entire remaining expression after a JSON operator.
// Bind these operators left-to-right, above comparisons and below arithmetic.
#[derive(Debug)]
struct MotionDialect(PostgreSqlDialect);

impl MotionDialect {
    fn json_operator(parser: &SqlParser) -> Option<JsonOperator> {
        match parser.peek_token().token {
            Token::Arrow => Some(JsonOperator::Arrow),
            Token::LongArrow => Some(JsonOperator::LongArrow),
            Token::AtArrow => Some(JsonOperator::AtArrow),
            _ => None,
        }
    }
}

impl Dialect for MotionDialect {
    fn dialect(&self) -> std::any::TypeId {
        self.0.dialect()
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        self.0.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        self.0.is_identifier_part(ch)
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        self.0.supports_filter_during_aggregation()
    }

    fn supports_group_by_expr(&self) -> bool {
        self.0.supports_group_by_expr()
    }

    fn parse_statement(
        &self,
        parser: &mut SqlParser,
    ) -> Option<Result<ast::Statement, ParserError>> {
        self.0.parse_statement(parser)
    }

    fn get_next_precedence(&self, parser: &SqlParser) -> Option<Result<u8, ParserError>> {
        Self::json_operator(parser).map(|_| Ok(24))
    }

    fn parse_infix(
        &self,
        parser: &mut SqlParser,
        expr: &ast::Expr,
        precedence: u8,
    ) -> Option<Result<ast::Expr, ParserError>> {
        let operator = Self::json_operator(parser)?;
        parser.next_token();
        Some(
            parser
                .parse_subexpr(precedence)
                .map(|right| ast::Expr::JsonAccess {
                    left: Box::new(expr.clone()),
                    operator,
                    right: Box::new(right),
                }),
        )
    }
}

/// Errors that can occur during SQL parsing.
#[derive(Debug, Error)]
pub enum ParseError {
    /// Error from the underlying sqlparser crate.
    #[error("SQL syntax error: {0}")]
    Syntax(String),

    /// Unsupported SQL feature.
    #[error("Unsupported SQL feature: {0}")]
    Unsupported(String),

    /// Invalid identifier.
    #[error("Invalid identifier: {0}")]
    InvalidIdentifier(String),

    /// Invalid literal value.
    #[error("Invalid literal: {0}")]
    InvalidLiteral(String),

    /// Type mismatch.
    #[error("Type error: {0}")]
    TypeError(String),

    /// Empty query.
    #[error("Empty query")]
    EmptyQuery,
}

impl From<sqlparser::parser::ParserError> for ParseError {
    fn from(err: sqlparser::parser::ParserError) -> Self {
        ParseError::Syntax(err.to_string())
    }
}

/// Result type for parsing operations.
pub type ParseResult<T> = Result<T, ParseError>;

/// SQL Parser for MotionDB.
///
/// Uses PostgreSQL dialect by default for compatibility with common tools.
pub struct Parser;

impl Parser {
    /// Parse a single PostgreSQL statement before binding parameters.
    pub fn template(sql: &str) -> ParseResult<ast::Statement> {
        let mut statements = SqlParser::parse_sql(&MotionDialect(PostgreSqlDialect {}), sql)?;
        if statements.len() != 1 {
            return Err(ParseError::Syntax("expected one statement".into()));
        }
        Ok(statements.remove(0))
    }

    /// Parses a SQL string into a list of statements.
    pub fn parse(sql: &str) -> ParseResult<Vec<Statement>> {
        if sql.trim().is_empty() {
            return Err(ParseError::EmptyQuery);
        }

        let dialect = MotionDialect(PostgreSqlDialect {});
        let mut parser = SqlParser::new(&dialect).try_with_sql(sql)?;
        let mut statements = Vec::new();
        loop {
            while parser.consume_token(&Token::SemiColon) {}
            if parser.peek_token().token == Token::EOF {
                break;
            }
            let keyword = |p: &SqlParser, name: &str| matches!(p.peek_token().token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(name));
            let vacuum = keyword(&parser, "vacuum");
            if vacuum || keyword(&parser, "analyze") {
                parser.next_token();
                let analyze = vacuum && keyword(&parser, "analyze");
                if analyze {
                    parser.next_token();
                }
                if keyword(&parser, "full") || keyword(&parser, "verbose") {
                    return Err(ParseError::Syntax("unsupported maintenance option".into()));
                }
                let table = match parser.peek_token().token {
                    Token::EOF | Token::SemiColon => None,
                    Token::Word(w) if !w.value.is_empty() => {
                        parser.next_token();
                        Some(w.value)
                    }
                    _ => return Err(ParseError::Syntax("expected a table name".into())),
                };
                statements.push(if vacuum {
                    Statement::Vacuum { table, analyze }
                } else {
                    Statement::Analyze(table)
                });
            } else {
                statements.push(Statement::from_sql_ast(parser.parse_statement()?)?);
            }
            if !matches!(parser.peek_token().token, Token::EOF | Token::SemiColon) {
                return Err(ParseError::Syntax("expected end of statement".into()));
            }
        }
        if statements.is_empty() {
            return Err(ParseError::EmptyQuery);
        }
        Ok(statements)
    }

    /// Parses a single SQL statement.
    pub fn parse_one(sql: &str) -> ParseResult<Statement> {
        let mut statements = Self::parse(sql)?;
        if statements.len() != 1 {
            return Err(ParseError::Syntax(format!(
                "Expected 1 statement, got {}",
                statements.len()
            )));
        }
        Ok(statements.remove(0))
    }

    /// Parses a SQL expression.
    pub fn parse_expr(sql: &str) -> ParseResult<Expr> {
        let dialect = MotionDialect(PostgreSqlDialect {});
        let mut parser = SqlParser::new(&dialect).try_with_sql(sql)?;
        let expr = parser.parse_expr()?;
        Expr::from_sql_ast(expr)
    }
}

/// A column reference (table.column or just column).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnRef {
    /// Optional table or alias name.
    pub table: Option<String>,
    /// Column name.
    pub column: String,
}

impl ColumnRef {
    /// Creates a new column reference.
    pub fn new(column: impl Into<String>) -> Self {
        Self {
            table: None,
            column: column.into(),
        }
    }

    /// Creates a column reference with a table qualifier.
    pub fn qualified(table: impl Into<String>, column: impl Into<String>) -> Self {
        Self {
            table: Some(table.into()),
            column: column.into(),
        }
    }

    /// Returns true if this column has a table qualifier.
    pub fn is_qualified(&self) -> bool {
        self.table.is_some()
    }
}

impl fmt::Display for ColumnRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(ref table) = self.table {
            write!(f, "{}.{}", table, self.column)
        } else {
            write!(f, "{}", self.column)
        }
    }
}

/// A table reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRef {
    /// Optional schema name.
    pub schema: Option<String>,
    /// Table name.
    pub table: String,
    /// Optional alias.
    pub alias: Option<String>,
}

impl TableRef {
    /// Creates a new table reference.
    pub fn new(table: impl Into<String>) -> Self {
        Self {
            schema: None,
            table: table.into(),
            alias: None,
        }
    }

    /// Creates a table reference with a schema.
    pub fn with_schema(schema: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            schema: Some(schema.into()),
            table: table.into(),
            alias: None,
        }
    }

    /// Adds an alias to the table reference.
    pub fn with_alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = Some(alias.into());
        self
    }

    /// Returns the effective name (alias or table name).
    pub fn effective_name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.table)
    }
}

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(ref schema) = self.schema {
            write!(f, "{}.{}", schema, self.table)?;
        } else {
            write!(f, "{}", self.table)?;
        }
        if let Some(ref alias) = self.alias {
            write!(f, " AS {}", alias)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_simple_select() {
        let sql = "SELECT id, name FROM users";
        let statements = Parser::parse(sql).unwrap();
        assert_eq!(statements.len(), 1);

        match &statements[0] {
            Statement::Select(select) => {
                assert_eq!(select.columns.len(), 2);
                assert_eq!(select.from.len(), 1);
            }
            _ => panic!("Expected SELECT statement"),
        }
    }

    #[test]
    fn test_parse_select_with_where() {
        let sql = "SELECT * FROM users WHERE age > 18";
        let stmt = Parser::parse_one(sql).unwrap();

        match stmt {
            Statement::Select(select) => {
                assert!(select.where_clause.is_some());
            }
            _ => panic!("Expected SELECT statement"),
        }
    }

    #[test]
    fn test_parse_insert() {
        let sql = "INSERT INTO users (id, name) VALUES (1, 'Alice')";
        let stmt = Parser::parse_one(sql).unwrap();

        match stmt {
            Statement::Insert(insert) => {
                assert_eq!(insert.table.table, "users");
                assert_eq!(insert.columns.len(), 2);
            }
            _ => panic!("Expected INSERT statement"),
        }
    }

    #[test]
    fn test_parse_create_table() {
        let sql = "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(255) NOT NULL)";
        let stmt = Parser::parse_one(sql).unwrap();

        match stmt {
            Statement::CreateTable(ct) => {
                assert_eq!(ct.name.table, "users");
                assert_eq!(ct.columns.len(), 2);
            }
            _ => panic!("Expected CREATE TABLE statement"),
        }
    }

    #[test]
    fn test_parse_create_database() {
        let sql = "CREATE DATABASE IF NOT EXISTS app1";
        let stmt = Parser::parse_one(sql).unwrap();
        match &stmt {
            Statement::CreateDatabase {
                name,
                if_not_exists,
            } => {
                assert_eq!(name, "app1");
                assert!(*if_not_exists);
            }
            _ => panic!("Expected CREATE DATABASE statement, got {:?}", stmt),
        }
    }

    #[test]
    fn test_parse_empty_query() {
        let result = Parser::parse("");
        assert!(matches!(result, Err(ParseError::EmptyQuery)));
    }

    #[test]
    fn test_column_ref() {
        let col = ColumnRef::new("id");
        assert_eq!(col.to_string(), "id");
        assert!(!col.is_qualified());

        let col = ColumnRef::qualified("users", "id");
        assert_eq!(col.to_string(), "users.id");
        assert!(col.is_qualified());
    }

    #[test]
    fn test_table_ref() {
        let table = TableRef::new("users");
        assert_eq!(table.to_string(), "users");

        let table = TableRef::with_schema("public", "users");
        assert_eq!(table.to_string(), "public.users");

        let table = TableRef::new("users").with_alias("u");
        assert_eq!(table.to_string(), "users AS u");
        assert_eq!(table.effective_name(), "u");
    }
}
