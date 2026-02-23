use std::{collections::HashSet, sync::Arc};

use dashmap::DashMap;
use tokio::sync::{mpsc, oneshot};

use crate::websocket::{
    downstream::DownStreamCmd,
    types::{
        connection::{Connection, ConnectionId},
        errors::{WsError, WsResult},
        subscription::{Subscription, SubscriptionId},
        ws::WsOut,
    },
};

#[derive(Debug)]
pub struct RouterInner {
    /// Connections.
    pub connections: DashMap<ConnectionId, Connection>,
    /// Subscriptions with their associated connection IDs.
    pub subscriptions: DashMap<SubscriptionId, (Subscription, ConnectionId)>,
    /// Connection to subscriptions.
    pub conn2subs: DashMap<ConnectionId, HashSet<SubscriptionId>>,
}

impl Default for RouterInner {
    fn default() -> Self {
        Self::new()
    }
}

impl RouterInner {
    pub fn new() -> Self {
        Self {
            connections: DashMap::new(),
            subscriptions: DashMap::new(),
            conn2subs: DashMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Router {
    inner: Arc<RouterInner>,
    downstream_tx: mpsc::Sender<DownStreamCmd>,
}

impl Router {
    pub fn new(downstream_tx: mpsc::Sender<DownStreamCmd>) -> Self {
        Self { inner: Arc::new(RouterInner::new()), downstream_tx }
    }

    pub fn inner(&self) -> &RouterInner {
        &self.inner
    }

    pub fn add_subscription_mapping(
        &self,
        subscription_id: SubscriptionId,
        subscription: Subscription,
        conn_id: ConnectionId,
    ) {
        self.inner.subscriptions.insert(subscription_id, (subscription, conn_id));
        let mut conn_subs = self.inner.conn2subs.entry(conn_id).or_default();
        conn_subs.insert(subscription_id);
    }

    pub fn remove_subscription_mapping(&self, subscription_id: SubscriptionId) {
        if let Some((_, (_subscription, conn_id))) =
            self.inner.subscriptions.remove(&subscription_id)
        {
            let mut remove_conn_entry = false;
            if let Some(mut subs) = self.inner.conn2subs.get_mut(&conn_id) {
                subs.remove(&subscription_id);
                remove_conn_entry = subs.is_empty();
            }

            if remove_conn_entry {
                self.inner.conn2subs.remove(&conn_id);
            }
        }
    }

    /// Add a new connection to the router
    pub async fn add_connection(&self, conn_id: ConnectionId, tx: mpsc::UnboundedSender<WsOut>) {
        self.inner.connections.insert(conn_id, Connection { id: conn_id, tx });
        tracing::info!("Added connection from {:?}", conn_id);
    }

    /// Remove a connection from the router
    pub async fn remove_connection(&self, conn_id: ConnectionId) {
        self.inner.connections.remove(&conn_id);

        // Clean up all subscriptions for this connection
        if let Some((_, subscription_ids)) = self.inner.conn2subs.remove(&conn_id) {
            for sub_id in subscription_ids {
                self.inner.subscriptions.remove(&sub_id);
                let (ack_tx, ack_rx) = oneshot::channel();
                if let Err(e) =
                    self.downstream_tx.send(DownStreamCmd::unsubscribe(sub_id, ack_tx)).await
                {
                    tracing::error!("Failed to unsubscribe: {}", e);
                }
                let _ = ack_rx.await;
            }
        }
        tracing::info!("Removed connection from {:?}", conn_id);
    }

    /// Subscribe a connection to a topic
    pub async fn subscribe(
        &self,
        conn_id: ConnectionId,
        subscription: &Subscription,
    ) -> WsResult<SubscriptionId> {
        let subscription_id = Subscription::new_id();

        self.add_subscription_mapping(subscription_id, subscription.clone(), conn_id);

        let (ack_tx, ack_rx) = oneshot::channel();
        if let Err(err) = self
            .downstream_tx
            .send(DownStreamCmd::subscribe(subscription_id, subscription.clone(), ack_tx))
            .await
        {
            self.remove_subscription_mapping(subscription_id);
            return Err(WsError::internal(format!(
                "failed to forward subscribe to downstream: {err}"
            )));
        }

        match ack_rx.await {
            Ok(Ok(())) => Ok(subscription_id),
            Ok(Err(err)) => {
                self.remove_subscription_mapping(subscription_id);
                Err(err)
            }
            Err(err) => {
                self.remove_subscription_mapping(subscription_id);
                Err(WsError::internal(format!("failed to receive subscribe result: {err}")))
            }
        }
    }

    /// Unsubscribe a connection from a topic
    pub async fn unsubscribe(
        &self,
        conn_id: ConnectionId,
        subscription_id: SubscriptionId,
    ) -> WsResult<()> {
        let subscription_owner = self
            .inner
            .subscriptions
            .get(&subscription_id)
            .map(|entry| entry.value().1)
            .ok_or(WsError::SubscriptionNotFound { subscription_id })?;

        if subscription_owner != conn_id {
            return Err(WsError::SubscriptionNotFound { subscription_id });
        }

        let (ack_tx, ack_rx) = oneshot::channel();
        self.downstream_tx
            .send(DownStreamCmd::unsubscribe(subscription_id, ack_tx))
            .await
            .map_err(|err| {
                WsError::internal(format!("failed to forward unsubscribe to downstream: {err}"))
            })?;

        match ack_rx.await {
            Ok(Ok(())) => {
                self.remove_subscription_mapping(subscription_id);
                Ok(())
            }
            Ok(Err(err)) => Err(err),
            Err(err) => {
                Err(WsError::internal(format!("failed to receive unsubscribe result: {err}")))
            }
        }
    }

    /// Get all connections subscribed to a specific subscription type
    pub fn get_subscribers(&self, subscription: &Subscription) -> Vec<ConnectionId> {
        let mut subscribers = Vec::new();

        for subscription_entry in self.inner.subscriptions.iter() {
            let value = subscription_entry.value();
            if &value.0 == subscription {
                subscribers.push(value.1);
            }
        }

        subscribers
    }

    /// Get connection ID for a specific subscription ID
    pub fn get_connection_by_subscription(
        &self,
        subscription_id: SubscriptionId,
    ) -> Option<ConnectionId> {
        self.inner
            .subscriptions
            .get(&subscription_id)
            .map(|subscription_entry| subscription_entry.value().1)
    }

    /// Send a message to a specific connection
    pub fn send_to_connection(&self, conn_id: ConnectionId, message: WsOut) -> WsResult<()> {
        if let Some(connection) = self.inner.connections.get(&conn_id) {
            connection.send(message)?;
        }

        Ok(())
    }

    /// Send a message to the connection associated with a subscription ID
    pub fn send_to_subscription(
        &self,
        subscription_id: SubscriptionId,
        message: WsOut,
    ) -> WsResult<()> {
        if let Some(subscription_entry) = self.inner.subscriptions.get(&subscription_id) {
            let conn_id = subscription_entry.value().1;
            if let Some(connection) = self.inner.connections.get(&conn_id) {
                connection.send(message)?;
            }
        }

        Ok(())
    }

    /// Broadcast a message to all connections
    pub fn broadcast(&self, message: WsOut) -> Vec<WsError> {
        let mut errors = Vec::new();

        for connection in self.inner.connections.iter() {
            if let Err(e) = connection.send(message.clone()) {
                errors.push(e);
            }
        }

        errors
    }

    /// Get connection count
    pub fn connection_count(&self) -> usize {
        self.inner.connections.len()
    }

    /// Get subscription count
    pub fn subscription_count(&self) -> usize {
        self.inner.subscriptions.len()
    }

    /// Get all subscription IDs that match the predicate
    pub fn get_subscription_ids<F>(&self, predicate: F) -> Vec<SubscriptionId>
    where
        F: Fn(&Subscription) -> bool,
    {
        self.inner
            .subscriptions
            .iter()
            .filter_map(|entry| {
                let (subscription_id, (subscription, _conn_id)) = entry.pair();
                if predicate(subscription) { Some(*subscription_id) } else { None }
            })
            .collect()
    }
}
