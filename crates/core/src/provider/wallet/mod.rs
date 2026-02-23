pub mod cache;
pub mod user;

#[allow(unused)]
pub use wallet_lib::*;

use anyhow::Result;
use redis::{Client, TlsCertificates, aio::ConnectionManager};

#[derive(Clone)]
pub struct WalletRedisClient {
    mgr: ConnectionManager,
}

impl WalletRedisClient {
    pub async fn new(url: &str) -> Result<Self> {
        // This can be called successfully at most once in any process execution.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        // For Redis Cloud, the URL should be in the format:
        // without TLS: redis://username:password@host:port
        // with TLS: rediss://username:password@host:port
        let client = if url.starts_with("rediss://") {
            let tls_certs = TlsCertificates { client_tls: None, root_cert: None };
            Client::build_with_tls(url, tls_certs)?
        } else {
            Client::open(url)?
        };
        let mgr = ConnectionManager::new(client).await?;
        Ok(Self { mgr })
    }

    pub fn get_connection(&self) -> ConnectionManager {
        self.mgr.clone()
    }
}
