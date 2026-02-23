use std::sync::Arc;

use tokio::sync::Mutex;

use crate::parsers::{AsyncRx, AsyncTx};

type Subscribers<T> = Arc<Mutex<Vec<(&'static str, AsyncTx<T>)>>>;

#[derive(Clone, Default)]
pub struct Notifier<T> {
    subscribers: Subscribers<T>,
}

impl<T> Notifier<T>
where
    T: Clone + Send + 'static,
{
    pub fn new() -> Self {
        Self { subscribers: Arc::new(Mutex::new(Vec::new())) }
    }

    pub async fn subscribe(&self, name: &'static str) -> AsyncRx<T> {
        self.subscribe_with_capacity(name, 1024).await
    }

    pub async fn subscribe_with_capacity(&self, name: &'static str, capacity: usize) -> AsyncRx<T> {
        tracing::info!("registering async consumer {name}");
        let (tx, rx) = tokio::sync::mpsc::channel(capacity);
        self.subscribers.lock().await.push((name, tx));
        rx
    }

    pub async fn notify(&self, value: &T) {
        self.notify_with(value, |_, _| {}).await;
    }

    pub async fn notify_with<F>(&self, value: &T, mut on_subscriber: F)
    where
        F: FnMut(&'static str, &T),
    {
        let subscribers = {
            let guard = self.subscribers.lock().await;
            guard.clone()
        };

        let mut remove = Vec::new();

        for (name, tx) in subscribers {
            on_subscriber(name, value);

            if tx.send(value.clone()).await.is_err() {
                tracing::error!("async consumer {name} disconnected, removing");
                remove.push(name);
            }
        }

        if !remove.is_empty() {
            let mut guard = self.subscribers.lock().await;
            guard.retain(|(name, _)| !remove.contains(name));
        }
    }
}
