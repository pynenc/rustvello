//! Lists in pages ([`rustvello_core::page`]) as SQL.
//!
//! Times are stored as RFC 3339 text in UTC, and sort as text in the order of the
//! times: a fraction begins with `.`, no fraction with the `+` of the time zone, and `+`
//! sorts before `.`, and `.` before the digits.

use chrono::{DateTime, Utc};
use rusqlite::types::{FromSql, Value};
use rusqlite::{params_from_iter, Connection, Row};
use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{Count, Order, PageSize};

use crate::db::{parse_timestamp, sql_err};

pub(crate) fn get<T: FromSql>(row: &Row<'_>, column: usize) -> RustvelloResult<T> {
    row.get(column).map_err(sql_err)
}

pub(crate) fn get_time(row: &Row<'_>, column: usize) -> RustvelloResult<DateTime<Utc>> {
    parse_timestamp(&get::<String>(row, column)?)
}

/// A number of lines for `LIMIT`.
pub(crate) fn limit(lines: usize) -> i64 {
    i64::try_from(lines).unwrap_or(i64::MAX)
}

/// Most lines that one page looks at. Where no index serves the whole filter, it takes
/// few of many lines: the page is short then and has a cursor, and the caller goes on
/// where it wants.
pub(crate) const MOST_LOOKS: usize = 10_000;

/// The columns of a list that give its order: a time, and what tells lines of the same
/// time apart.
#[derive(Clone, Copy)]
pub(crate) struct Place {
    pub time: &'static str,
    pub id: &'static str,
}

/// A line of a list: its time and its id.
pub(crate) type Line = (DateTime<Utc>, String);

/// A statement put together from parts. Each `?` has its value in `values`, in order.
pub(crate) struct Query {
    sql: String,
    values: Vec<Value>,
    filtered: bool,
}

impl Query {
    pub(crate) fn new(sql: &str) -> Self {
        Self {
            sql: sql.to_owned(),
            values: Vec::new(),
            filtered: false,
        }
    }

    /// Text without a value. A condition after it begins a new `WHERE`.
    pub(crate) fn add(&mut self, sql: &str) {
        self.sql.push_str(sql);
        self.filtered = false;
    }

    /// Values of `?` in the text so far.
    pub(crate) fn values(&mut self, values: impl IntoIterator<Item = Value>) {
        self.values.extend(values);
    }

    /// One more condition for all lines.
    pub(crate) fn filter(&mut self, condition: &str, values: impl IntoIterator<Item = Value>) {
        self.sql
            .push_str(if self.filtered { " AND " } else { " WHERE " });
        self.sql.push_str(condition);
        self.values(values);
        self.filtered = true;
    }

    /// Lines from `start` to `end`, after the cursor. Of the cursor and the limit on the
    /// same side only the closer one is asked for: with both, the index could be read
    /// from the farther one, and a late page would cost all pages before it.
    pub(crate) fn between(
        &mut self,
        place: Place,
        order: Order,
        [mut start, mut end]: [Option<DateTime<Utc>>; 2],
        after: Option<(DateTime<Utc>, Value)>,
    ) {
        let Place { time, id } = place;
        if let Some((at, line)) = after {
            let (limit, sign) = match order {
                Order::OldestFirst => (&mut start, ">"),
                Order::NewestFirst => (&mut end, "<"),
            };
            let closer = limit.is_none_or(|limit| match order {
                Order::OldestFirst => at >= limit,
                Order::NewestFirst => at <= limit,
            });
            if closer {
                *limit = None;
                self.filter(
                    &format!("({time}, {id}) {sign} (?, ?)"),
                    [at.to_rfc3339().into(), line],
                );
            }
        }
        if let Some(start) = start {
            self.filter(&format!("{time} >= ?"), [start.to_rfc3339().into()]);
        }
        if let Some(end) = end {
            self.filter(&format!("{time} <= ?"), [end.to_rfc3339().into()]);
        }
    }

    /// The end of a statement for one page and the line that tells of the next one.
    pub(crate) fn page(&mut self, place: Place, order: Order, size: PageSize) {
        let Place { time, id } = place;
        let direction = match order {
            Order::OldestFirst => "ASC",
            Order::NewestFirst => "DESC",
        };
        self.add(&format!(
            " ORDER BY {time} {direction}, {id} {direction} LIMIT {}",
            size.and_one()
        ));
    }

    /// Of this list, the last line that one page looks at ([`MOST_LOOKS`]). `None`: the
    /// list ends before. It has the two columns of `place`, newest first, and only
    /// conditions that an index serves.
    pub(crate) fn last_look(
        mut self,
        conn: &Connection,
        place: Place,
    ) -> RustvelloResult<Option<Line>> {
        let Place { time, id } = place;
        self.add(&format!(
            " ORDER BY {time} DESC, {id} DESC LIMIT 1 OFFSET {}",
            MOST_LOOKS - 1
        ));
        let found = self.rows(conn, |row| Ok((get_time(row, 0)?, get::<String>(row, 1)?)))?;
        Ok(found.into_iter().next())
    }

    /// Only the lines down to this one, in a list that begins with the newest.
    pub(crate) fn down_to(&mut self, place: Place, (at, line): &Line) {
        let Place { time, id } = place;
        self.filter(
            &format!("({time}, {id}) >= (?, ?)"),
            [at.to_rfc3339().into(), line.clone().into()],
        );
    }

    pub(crate) fn rows<T>(
        &self,
        conn: &Connection,
        mut read: impl FnMut(&Row<'_>) -> RustvelloResult<T>,
    ) -> RustvelloResult<Vec<T>> {
        let mut statement = conn.prepare(&self.sql).map_err(sql_err)?;
        let mut rows = statement
            .query(params_from_iter(&self.values))
            .map_err(sql_err)?;
        let mut found = Vec::new();
        while let Some(row) = rows.next().map_err(sql_err)? {
            found.push(read(row)?);
        }
        Ok(found)
    }

    /// How many lines this finds, counted no further than one more than `most`.
    pub(crate) fn count(self, conn: &Connection, most: u64) -> RustvelloResult<Count> {
        let sql = format!(
            "SELECT COUNT(*) FROM ({} LIMIT {})",
            self.sql,
            one_more(most)
        );
        let found: i64 = conn
            .query_row(&sql, params_from_iter(&self.values), |row| row.get(0))
            .map_err(sql_err)?;
        Ok(Count::up_to(found.unsigned_abs(), most))
    }
}

/// The `LIMIT` of a count that stops at `most`: one line more tells that there are more.
pub(crate) fn one_more(most: u64) -> i64 {
    i64::try_from(most).unwrap_or(i64::MAX).saturating_add(1)
}

/// The different values of `column`, in order: ?1 is the value they come after, ?2 how
/// many. Each is one search in an index that begins with the column, so the cost does
/// not depend on how many rows share a value. `only` narrows the rows.
pub(crate) fn distinct(table: &str, column: &str, only: &str) -> String {
    let next = |after: &str| {
        format!(
            "(SELECT {column} FROM {table} WHERE {column} > {after}{only}
              ORDER BY {column} LIMIT 1)"
        )
    };
    format!(
        "WITH RECURSIVE found(name) AS (
             SELECT {}
             UNION ALL SELECT {} FROM found WHERE name IS NOT NULL
             LIMIT ?2)
         SELECT name FROM found WHERE name IS NOT NULL",
        next("?1"),
        next("found.name")
    )
}

/// The values of [`distinct`] after `after`, one more than the page.
pub(crate) fn next_values(
    conn: &Connection,
    sql: &str,
    after: &str,
    size: PageSize,
) -> RustvelloResult<Vec<String>> {
    let mut statement = conn.prepare_cached(sql).map_err(sql_err)?;
    let names = statement
        .query_map(rusqlite::params![after, limit(size.and_one())], |row| {
            row.get(0)
        })
        .map_err(sql_err)?
        .collect::<Result<Vec<String>, _>>()
        .map_err(sql_err)?;
    Ok(names)
}
