//! Lists in pages ([`rustvello_core::page`]) as SQL.
//!
//! Ids are compared byte by byte, whatever the language of the database is. So the order
//! of a list, its cursor and the index that serves both say `COLLATE "C"`: with another
//! collation the server could not read the index in the order of the list.

use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{Count, Order, PageSize};
use tokio_postgres::{types::ToSql, Row};

use crate::db::Database;

/// A parameter of a statement.
pub(crate) type Value = Box<dyn ToSql + Sync + Send>;

pub(crate) fn value(value: impl ToSql + Sync + Send + 'static) -> Value {
    Box::new(value)
}

/// A number of lines for `LIMIT`.
pub(crate) fn limit(lines: usize) -> i64 {
    i64::try_from(lines).unwrap_or(i64::MAX)
}

/// Most lines that one page looks at. Where no index serves the whole filter, it takes
/// few of many lines: the page is short then and has a cursor, and the caller goes on
/// where it wants.
pub(crate) const MOST_LOOKS: usize = 10_000;

/// A line of a list: its time and its id.
pub(crate) type Line = (DateTime<Utc>, String);

/// The columns of a list that give its order: a time, and what tells lines of the same
/// time apart.
#[derive(Clone, Copy)]
pub(crate) struct Place {
    pub time: &'static str,
    pub id: &'static str,
}

/// A statement put together from parts. Each `?` in a part has its value beside it, and
/// is sent as a parameter: the text stays the same for all values, so a connection
/// prepares it once.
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

    fn push(&mut self, sql: &str, values: impl IntoIterator<Item = Value>) {
        let mut parts = sql.split('?');
        self.sql.push_str(parts.next().unwrap_or_default());
        for (value, part) in values.into_iter().zip(parts) {
            self.values.push(value);
            self.sql.push('$');
            self.sql.push_str(&self.values.len().to_string());
            self.sql.push_str(part);
        }
    }

    /// More text. A condition after it begins a new `WHERE`.
    pub(crate) fn add(&mut self, sql: &str, values: impl IntoIterator<Item = Value>) {
        self.push(sql, values);
        self.filtered = false;
    }

    /// One more condition for all lines.
    pub(crate) fn filter(&mut self, condition: &str, values: impl IntoIterator<Item = Value>) {
        self.sql
            .push_str(if self.filtered { " AND " } else { " WHERE " });
        self.push(condition, values);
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
                self.filter(&format!("({time}, {id}) {sign} (?, ?)"), [value(at), line]);
            }
        }
        if let Some(start) = start {
            self.filter(&format!("{time} >= ?"), [value(start)]);
        }
        if let Some(end) = end {
            self.filter(&format!("{time} <= ?"), [value(end)]);
        }
    }

    pub(crate) fn order_by(&mut self, place: Place, order: Order) {
        let Place { time, id } = place;
        let direction = match order {
            Order::OldestFirst => "ASC",
            Order::NewestFirst => "DESC",
        };
        self.add(
            &format!(" ORDER BY {time} {direction}, {id} {direction}"),
            [],
        );
    }

    /// The end of a statement: the first `lines` in the order of the list.
    pub(crate) fn first(&mut self, place: Place, order: Order, lines: usize) {
        self.order_by(place, order);
        self.add(" LIMIT ?", [value(limit(lines))]);
    }

    /// The end of a statement for one page and the line that tells of the next one.
    pub(crate) fn page(&mut self, place: Place, order: Order, size: PageSize) {
        self.first(place, order, size.and_one());
    }

    /// Of this list, the last line that one page looks at ([`MOST_LOOKS`]), if there are
    /// so many. It has the two columns of `place`, and only conditions that an index
    /// serves. The newest lines come first.
    pub(crate) fn last_look(&mut self, place: Place) {
        self.order_by(place, Order::NewestFirst);
        self.add(" LIMIT 1 OFFSET ?", [value(limit(MOST_LOOKS - 1))]);
    }

    /// Only the lines down to this one, in a list that begins with the newest.
    pub(crate) fn down_to(&mut self, place: Place, (at, line): &Line) {
        let Place { time, id } = place;
        let last = [value(*at), value(line.clone())];
        self.filter(&format!("({time}, {id}) >= (?, ?)"), last);
    }

    /// The answer of [`Self::last_look`]. `None`: the list ends before.
    pub(crate) async fn line(&self, db: &Database) -> RustvelloResult<Option<Line>> {
        let rows = self.rows(db).await?;
        Ok(rows.first().map(|row| (row.get(0), row.get(1))))
    }

    pub(crate) fn sql(&self) -> &str {
        &self.sql
    }

    pub(crate) fn params(&self) -> Vec<&(dyn ToSql + Sync)> {
        self.values
            .iter()
            .map(|value| &**value as &(dyn ToSql + Sync))
            .collect()
    }

    pub(crate) async fn rows(&self, db: &Database) -> RustvelloResult<Vec<Row>> {
        let client = db.conn().await?;
        client.query(&self.sql, &self.params()).await
    }

    /// The same question for how many lines there are: no more than one more than `most`.
    pub(crate) fn counted(mut self, most: u64) -> Self {
        self.sql.insert_str(0, "SELECT COUNT(*) FROM (");
        self.add(" LIMIT ?) found", [value(one_more(most))]);
        self
    }

    pub(crate) async fn count(self, db: &Database, most: u64) -> RustvelloResult<Count> {
        let rows = self.counted(most).rows(db).await?;
        Ok(rows
            .first()
            .map_or_else(|| Count::up_to(0, most), |row| read_count(row, 0, most)))
    }
}

pub(crate) fn read_count(row: &Row, column: usize, most: u64) -> Count {
    Count::up_to(row.get::<_, i64>(column).unsigned_abs(), most)
}

/// The `LIMIT` of a count that stops at `most`: one line more tells that there are more.
pub(crate) fn one_more(most: u64) -> i64 {
    i64::try_from(most).unwrap_or(i64::MAX).saturating_add(1)
}

/// The first `most` different values of `column` after `after`, in the order of their
/// bytes. Each is one search in an index that begins with the column, so the cost does
/// not depend on how many rows share a value. `only` narrows the rows.
///
/// The recursion comes in this order by itself. An `ORDER BY` at its end would need all
/// values before the first one.
pub(crate) fn distinct(table: &str, column: &str, only: &str, after: &str, most: usize) -> Query {
    let next = |after: &str| {
        format!(
            "SELECT {column} COLLATE \"C\" FROM {table} WHERE {column} COLLATE \"C\" > {after}{only} \
             ORDER BY {column} COLLATE \"C\" LIMIT 1"
        )
    };
    let mut query = Query::new("WITH RECURSIVE found(name) AS ((");
    query.add(&next("?"), [value(after.to_owned())]);
    query.add(
        &format!(
            ") UNION ALL SELECT ({}) FROM found WHERE found.name IS NOT NULL) \
             SELECT name FROM found WHERE name IS NOT NULL LIMIT ?",
            next("found.name")
        ),
        [value(limit(most))],
    );
    query
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLACE: Place = Place {
        time: "at",
        id: "id",
    };

    fn at(seconds: i64) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp(seconds, 0)
    }

    #[test]
    fn a_statement_numbers_its_values() {
        let mut query = Query::new("SELECT 1 FROM t");
        query.filter("a = ? AND b = ?", [value(1_i64), value("x")]);
        query.filter("c IS NULL", []);
        query.page(PLACE, Order::NewestFirst, PageSize::new(2));
        assert_eq!(
            query.sql(),
            "SELECT 1 FROM t WHERE a = $1 AND b = $2 AND c IS NULL \
             ORDER BY at DESC, id DESC LIMIT $3"
        );
        assert_eq!(query.params().len(), 3);
    }

    /// Of two limits on one side a late page asks for the closer one only.
    #[test]
    fn a_page_begins_at_the_closer_limit() {
        for (order, cursor, expected) in [
            (
                Order::NewestFirst,
                5,
                " WHERE (at, id) < ($1, $2) AND at >= $3",
            ),
            (Order::NewestFirst, 10, " WHERE at >= $1 AND at <= $2"),
            (
                Order::OldestFirst,
                5,
                " WHERE (at, id) > ($1, $2) AND at <= $3",
            ),
            (Order::OldestFirst, 1, " WHERE at >= $1 AND at <= $2"),
        ] {
            let mut query = Query::new("");
            let after = at(cursor).map(|at| (at, value("x")));
            query.between(PLACE, order, [at(2), at(9)], after);
            assert_eq!(query.sql(), expected, "{order:?} after {cursor}");
        }
    }
}
