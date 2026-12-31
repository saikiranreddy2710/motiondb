//! Bounded, process-local statement statistics. Never retain literal values.
use motion_sql::executor::{Row, Value};
use motion_sql::logical::{Field, Schema, TableMeta};
use motion_sql::parser::DataType;
use parking_lot::Mutex;
use sqlparser::{
    dialect::PostgreSqlDialect,
    tokenizer::{Token, Tokenizer},
};
use std::collections::HashMap;

pub(crate) const VIEW: &str = "pg_stat_statements";

pub(crate) fn metadata() -> TableMeta {
    use DataType::*;
    TableMeta::new(
        VIEW,
        Schema::new(vec![
            Field::not_null("query", Text),
            Field::not_null("calls", BigInt),
            Field::not_null("rows", BigInt),
            Field::not_null("errors", BigInt),
            Field::not_null("total_exec_time", Double),
            Field::not_null("mean_exec_time", Double),
            Field::not_null("min_exec_time", Double),
            Field::not_null("max_exec_time", Double),
        ]),
    )
}

pub(super) fn shapes(sql: &str) -> Vec<String> {
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
        return vec![];
    };
    tokens
        .split(|t| matches!(t, Token::SemiColon))
        .filter_map(|part| {
            let mut text = String::new();
            let mut n = 0;
            for token in part {
                use Token::*;
                let word = match token {
                    Whitespace(_) => continue,
                    Number(..)
                    | SingleQuotedString(_)
                    | DoubleQuotedString(_)
                    | DollarQuotedString(_)
                    | SingleQuotedByteStringLiteral(_)
                    | DoubleQuotedByteStringLiteral(_)
                    | RawStringLiteral(_)
                    | NationalStringLiteral(_)
                    | EscapedStringLiteral(_)
                    | HexStringLiteral(_)
                    | Placeholder(_) => {
                        n += 1;
                        format!("${n}")
                    }
                    Word(w) if w.quote_style.is_none() => w.value.to_lowercase(),
                    _ => token.to_string(),
                };
                if !text.is_empty() {
                    text.push(' ');
                }
                text.push_str(&word);
                if text.len() > 2048 {
                    text = text.chars().take(512).collect();
                    text.push_str("…");
                    break;
                }
            }
            (!text.is_empty()).then_some(text)
        })
        .collect()
}

#[derive(Default)]
struct Meter {
    calls: i64,
    rows: i64,
    errors: i64,
    total: f64,
    min: f64,
    max: f64,
}

#[derive(Default)]
pub(super) struct Statements(Mutex<HashMap<(String, String, String), Meter>>);
impl Statements {
    pub(super) fn record(&self, db: &str, user: &str, query: String, ms: f64, rows: Option<u64>) {
        let key = (db.to_owned(), user.to_owned(), query);
        let mut all = self.0.lock();
        if all.len() >= 1024 && !all.contains_key(&key) {
            if let Some(k) = all
                .iter()
                .min_by_key(|(_, v)| v.calls)
                .map(|(k, _)| k.clone())
            {
                all.remove(&k);
            }
        }
        let m = all.entry(key).or_default();
        m.min = if m.calls == 0 { ms } else { m.min.min(ms) };
        m.max = m.max.max(ms);
        m.calls += 1;
        m.total += ms;
        m.errors += i64::from(rows.is_none());
        m.rows += rows.unwrap_or_default() as i64;
    }

    pub(super) fn snapshot(&self, db: &str, user: &str) -> Vec<Row> {
        self.0
            .lock()
            .iter()
            .filter(|((d, u, _), _)| d == db && u == user)
            .map(|((_, _, query), m)| {
                Row::new(vec![
                    Value::String(query.clone()),
                    Value::BigInt(m.calls),
                    Value::BigInt(m.rows),
                    Value::BigInt(m.errors),
                    Value::Double(m.total),
                    Value::Double(m.total / m.calls as f64),
                    Value::Double(m.min),
                    Value::Double(m.max),
                ])
            })
            .collect()
    }
}
