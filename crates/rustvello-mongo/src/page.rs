//! Pages of long lists, read from the end or the start of an index.
//!
//! Every list is in the order of a date field and then `_id`. A document of an older
//! version has no such field. MongoDB sorts a missing field before every date, so such a
//! document counts as the oldest; its time is [`OLDEST`].
//!
//! Dates have milliseconds. The `_id` decides between lines of the same one.

use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use mongodb::bson::{self, doc, Bson, Document};
use mongodb::options::{AggregateOptions, CountOptions, FindOptions, Hint};
use serde::de::DeserializeOwned;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Count, Order};

use crate::connection::{mongo_err, MongoPool};

/// The time of a line that has none.
pub(crate) const OLDEST: DateTime<Utc> = DateTime::<Utc>::UNIX_EPOCH;

pub(crate) fn date(at: DateTime<Utc>) -> bson::DateTime {
    bson::DateTime::from_millis(at.timestamp_millis())
}

/// The date in `field`, or [`OLDEST`].
pub(crate) fn time(document: &Document, field: &str) -> DateTime<Utc> {
    document
        .get_datetime(field)
        .ok()
        .and_then(|at| DateTime::from_timestamp_millis(at.timestamp_millis()))
        .unwrap_or(OLDEST)
}

/// The record that `data` holds as JSON.
pub(crate) fn from_data<T: DeserializeOwned>(document: &Document) -> RustvelloResult<T> {
    let serialization = |message| RustvelloError::Serialization { message };
    let data = document
        .get_str("data")
        .map_err(|error| serialization(error.to_string()))?;
    serde_json::from_str(data).map_err(|error| serialization(error.to_string()))
}

/// The `sort` of a list by `field`.
pub(crate) fn sorted_by(field: &str, order: Order) -> Document {
    let direction = match order {
        Order::OldestFirst => 1,
        Order::NewestFirst => -1,
    };
    doc! { field: direction, "_id": direction }
}

/// The part of a list by `field` that a page comes from: from `start` to `end`, both
/// included, and only what follows the place `after`.
///
/// The condition on `field` alone already bounds the index scan; [`past`] only drops
/// lines of the very moment of `after`.
pub(crate) fn part(
    field: &str,
    (start, end): (Option<DateTime<Utc>>, Option<DateTime<Utc>>),
    after: Option<(DateTime<Utc>, Bson)>,
    order: Order,
) -> Document {
    let mut times = Document::new();
    if let Some(start) = start {
        times.insert("$gte", date(start));
    }
    if let Some(end) = end {
        times.insert("$lte", date(end));
    }
    let Some((at, id)) = after else {
        return if times.is_empty() {
            Document::new()
        } else {
            doc! { field: times }
        };
    };
    // `$not` keeps the lines without a date, which every comparison leaves out.
    match order {
        Order::NewestFirst => times.insert("$not", doc! { "$gt": date(at) }),
        Order::OldestFirst if at > OLDEST => {
            let from = start.map_or(at, |start| start.max(at));
            times.insert("$gte", date(from))
        }
        Order::OldestFirst => times.insert("$not", doc! { "$lt": date(at) }),
    };
    let moment = if at > OLDEST {
        Bson::DateTime(date(at))
    } else {
        doc! { "$in": [Bson::Null, date(at)] }.into()
    };
    let mut part = doc! { field: times };
    part.extend(past(field, moment, id, order));
    part
}

/// Leaves out the last line that was read, `id` of the moment `at`, and those of the
/// same moment before it.
///
/// An `$or` of the lines to keep says the same. But the server reads the index once for
/// each side of an `$or`, from its start, and MongoDB 3.6 then sorts what it found.
pub(crate) fn past(
    field: &str,
    at: impl Into<Bson>,
    id: impl Into<Bson>,
    order: Order,
) -> Document {
    let seen = match order {
        Order::NewestFirst => "$gte",
        Order::OldestFirst => "$lte",
    };
    let (at, id): (Bson, Bson) = (at.into(), id.into());
    doc! { "$nor": [{ field: at, "_id": { seen: id } }] }
}

/// Some documents of `collection` in the order of an index.
#[derive(Default)]
pub(crate) struct Lines {
    pub(crate) collection: &'static str,
    pub(crate) filter: Document,
    /// The keys of the index that has the lines in the order of `sort`.
    pub(crate) index: Document,
    pub(crate) sort: Document,
    /// Empty: whole documents.
    pub(crate) fields: Document,
    /// Only for the methods that still have an offset: it costs as much as reading them.
    pub(crate) skip: usize,
    /// `usize::MAX`: all of them.
    pub(crate) most: usize,
}

impl Lines {
    pub(crate) async fn read(self, pool: &MongoPool) -> RustvelloResult<Vec<Document>> {
        // The server takes 0 for no limit at all.
        if self.most == 0 {
            return Ok(Vec::new());
        }
        let db = pool.db().await?;
        let options = FindOptions::builder()
            .sort(self.sort)
            .projection(self.fields)
            .skip(self.skip as u64)
            .limit(i64::try_from(self.most).ok())
            .hint(hint(pool, self.index))
            .build();
        db.collection::<Document>(self.collection)
            .find(self.filter)
            .with_options(options)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)
    }
}

/// The index to use. A query that names one the server does not have fails, so none is
/// named after the creation of the indexes failed.
fn hint(pool: &MongoPool, index: Document) -> Option<Hint> {
    pool.indexed().then_some(Hint::Keys(index))
}

/// Count documents, but no further than one more than `most`.
pub(crate) async fn count(
    pool: &MongoPool,
    collection: &str,
    filter: Document,
    index: Document,
    most: u64,
) -> RustvelloResult<Count> {
    let db = pool.db().await?;
    let options = CountOptions::builder()
        .limit(most.min(i64::MAX.unsigned_abs() - 1) + 1)
        .hint(hint(pool, index))
        .build();
    let found = db
        .collection::<Document>(collection)
        .count_documents(filter)
        .with_options(options)
        .await
        .map_err(mongo_err)?;
    Ok(Count::up_to(found, most))
}

/// The result of `stages`, which begin with a `$match` on `index`.
pub(crate) async fn aggregate(
    pool: &MongoPool,
    collection: &str,
    index: Document,
    stages: Vec<Document>,
) -> RustvelloResult<Vec<Document>> {
    let db = pool.db().await?;
    let options = AggregateOptions::builder()
        .allow_disk_use(true)
        .hint(hint(pool, index))
        .build();
    db.collection::<Document>(collection)
        .aggregate(stages)
        .with_options(options)
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(millis: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(millis).unwrap()
    }

    #[test]
    fn a_first_page_has_no_condition_but_the_range() {
        let all = part("at", (None, None), None, Order::NewestFirst);
        assert!(all.is_empty());
        let range = part("at", (Some(at(5)), Some(at(9))), None, Order::OldestFirst);
        let wanted = doc! { "at": { "$gte": date(at(5)), "$lte": date(at(9)) } };
        assert_eq!(range, wanted);
    }

    #[test]
    fn the_next_page_begins_after_the_last_line() {
        let place = Some((at(7), Bson::from("b")));
        let newest = part("at", (None, None), place.clone(), Order::NewestFirst);
        let wanted = doc! {
            "at": { "$not": { "$gt": date(at(7)) } },
            "$nor": [{ "at": date(at(7)), "_id": { "$gte": "b" } }],
        };
        assert_eq!(newest, wanted);
        let oldest = part("at", (Some(at(5)), None), place, Order::OldestFirst);
        let wanted = doc! {
            "at": { "$gte": date(at(7)) },
            "$nor": [{ "at": date(at(7)), "_id": { "$lte": "b" } }],
        };
        assert_eq!(oldest, wanted);
    }

    /// `$gte` would leave out the lines without a date, which stand at this place.
    #[test]
    fn a_page_may_begin_among_the_lines_without_a_date() {
        let place = Some((OLDEST, Bson::from("b")));
        let oldest = part("at", (None, None), place.clone(), Order::OldestFirst);
        let undated = doc! { "$in": [Bson::Null, date(OLDEST)] };
        let wanted = doc! {
            "at": { "$not": { "$lt": date(OLDEST) } },
            "$nor": [{ "at": undated.clone(), "_id": { "$lte": "b" } }],
        };
        assert_eq!(oldest, wanted);
        let newest = part("at", (None, None), place, Order::NewestFirst);
        let wanted = doc! {
            "at": { "$not": { "$gt": date(OLDEST) } },
            "$nor": [{ "at": undated, "_id": { "$gte": "b" } }],
        };
        assert_eq!(newest, wanted);
    }

    #[test]
    fn a_line_without_a_date_is_the_oldest() {
        assert_eq!(time(&doc! {}, "at"), OLDEST);
        assert_eq!(time(&doc! { "at": "yesterday" }, "at"), OLDEST);
        assert_eq!(time(&doc! { "at": date(at(3)) }, "at"), at(3));
    }
}
