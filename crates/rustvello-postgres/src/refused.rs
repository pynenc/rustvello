//! Why there is no connection, in words that may stand in a log: the cause has a name,
//! but the connection string, the user and the password never appear.

use std::error::Error;
use std::io;

use deadpool_postgres::{HookError, PoolError, TimeoutType};
use tokio_postgres::error::SqlState;

/// What the text of a failed name lookup begins with: it has no kind of its own.
const LOOKUP: &str = "failed to lookup address information";

/// The cause of `error` in a few words.
pub(crate) fn cause(error: &PoolError) -> String {
    match error {
        PoolError::Backend(error) | PoolError::PostCreateHook(HookError::Backend(error)) => {
            match error.as_db_error() {
                Some(answer) => of_server(answer.code(), answer.message()),
                None => of_driver(error),
            }
        }
        PoolError::PostCreateHook(HookError::Message(_)) => {
            "a hook of the pool refused the connection".into()
        }
        PoolError::Timeout(TimeoutType::Wait) => {
            "timed out: every connection of the pool is in use".into()
        }
        PoolError::Timeout(_) => "timed out: the server does not answer".into(),
        PoolError::Closed => "the pool is closed".into(),
        PoolError::NoRuntimeSpecified => "the pool has a timeout but no async runtime".into(),
    }
}

/// What the server answered.
fn of_server(code: &SqlState, message: &str) -> String {
    let advice = if *code == SqlState::TOO_MANY_CONNECTIONS {
        "; raise `max_connections` of the server or lower the pool size (`max_pool_size`) of \
         the workers"
    } else {
        ""
    };
    format!(
        "SQLSTATE {}: {}{advice}",
        code.code(),
        without_names(message)
    )
}

/// The kind of a failure that is no answer of the server.
fn of_driver(error: &tokio_postgres::Error) -> String {
    match error.source().and_then(|e| e.downcast_ref::<io::Error>()) {
        Some(cause) if cause.to_string().starts_with(LOOKUP) => {
            format!("{error}: name not found")
        }
        Some(cause) => format!("{error}: {}", cause.kind()),
        None => error.to_string(),
    }
}

/// A server quotes names of users, databases and hosts, with the marks of its language.
/// All from the first mark to the last goes, as a name may have such a mark itself.
fn without_names(message: &str) -> String {
    let mark = |c: char| "\"'`«»„“”‘’「」".contains(c);
    let Some(first) = message.find(mark) else {
        return message.to_owned();
    };
    let after = match message.rfind(mark) {
        Some(last) if last > first => message[last..].trim_start_matches(mark),
        _ => "",
    };
    format!("{}(..){after}", &message[..first])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Database, PostgresOptions};

    #[tokio::test]
    async fn a_port_where_nobody_listens_is_named_as_refused() {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = free.local_addr().unwrap().port();
        drop(free);
        let connection = format!("host=127.0.0.1 port={port} user=some-user password=some-word");
        let options = PostgresOptions::default();
        let error = Database::connect_with_options(&connection, "app", options).await;
        let text = error.err().expect("nobody listens").to_string();
        assert!(text.contains("connection refused"), "{text}");
        assert!(
            !text.contains("some-user") && !text.contains("some-word"),
            "{text}"
        );
    }

    #[test]
    fn an_answer_of_the_server_has_its_code_and_no_names() {
        let full = of_server(
            &SqlState::TOO_MANY_CONNECTIONS,
            "sorry, too many clients already",
        );
        assert!(full.starts_with("SQLSTATE 53300: sorry, too many clients already; raise"));
        for (message, shown) in [
            (
                "password authentication failed for user \"some\"user\"",
                "password authentication failed for user (..)",
            ),
            (
                "no pg_hba.conf entry for host \"10.0.0.1\", user \"some-user\", no encryption",
                "no pg_hba.conf entry for host (..), no encryption",
            ),
            (
                "Passwort-Authentifizierung für Benutzer »some-user« fehlgeschlagen",
                "Passwort-Authentifizierung für Benutzer (..) fehlgeschlagen",
            ),
            ("role \"cut", "role (..)"),
        ] {
            assert_eq!(
                of_server(&SqlState::INVALID_PASSWORD, message),
                format!("SQLSTATE 28P01: {shown}")
            );
        }
    }
}
