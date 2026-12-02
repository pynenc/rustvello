use lapin::{options::ConfirmSelectOptions, Channel, Connection, ConnectionProperties};
use tokio::sync::Mutex;

/// Manages a persistent AMQP connection and channel.
///
/// Reconnects lazily when a channel operation fails.
pub(crate) struct AmqpConnection {
    uri: String,
    state: Mutex<Option<(Connection, Channel)>>,
}

impl AmqpConnection {
    pub fn new(uri: &str) -> Self {
        Self {
            uri: uri.to_string(),
            state: Mutex::new(None),
        }
    }

    async fn connect(uri: &str) -> Result<(Connection, Channel), lapin::Error> {
        let conn = Connection::connect(uri, ConnectionProperties::default()).await?;
        let ch = conn.create_channel().await?;
        ch.confirm_select(ConfirmSelectOptions::default()).await?;
        Ok((conn, ch))
    }

    /// Get or create a channel, reconnecting if necessary.
    pub async fn channel(&self) -> Result<Channel, lapin::Error> {
        let mut guard = self.state.lock().await;
        if let Some((conn, ch)) = guard.as_ref() {
            if conn.status().connected() && ch.status().connected() {
                return Ok(ch.clone());
            }
        }
        let (conn, ch) = Self::connect(&self.uri).await?;
        *guard = Some((conn, ch.clone()));
        Ok(ch)
    }

    /// Open a separate channel on the shared connection.
    ///
    /// For operations the server may answer by closing the channel, such as a
    /// passive declare of a queue that does not exist: that closes only this
    /// channel, never the shared one. The channel closes when dropped.
    pub async fn scratch_channel(&self) -> Result<Channel, lapin::Error> {
        let mut guard = self.state.lock().await;
        if let Some((conn, _)) = guard.as_ref() {
            if conn.status().connected() {
                return conn.create_channel().await;
            }
        }
        let (conn, ch) = Self::connect(&self.uri).await?;
        let scratch = conn.create_channel().await?;
        *guard = Some((conn, ch));
        Ok(scratch)
    }
}
