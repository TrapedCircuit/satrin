use anyhow::Result;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use wallet_lib::user::SocialProvider;

use super::WalletRedisClient;

const USER_KEY_PREFIX: &str = "user";
const USER_VAULT_KEY_PREFIX: &str = "vault";
const USER_SUB_ACCOUNT_KEY_PREFIX: &str = "sub_account";

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Hash, Clone, Copy)]
pub enum Network {
    Ethereum,
    Solana,
}

impl std::fmt::Display for Network {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Network::Ethereum => write!(f, "ethereum"),
            Network::Solana => write!(f, "solana"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum WalletType {
    Embedded,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WalletResponse {
    pub id: String,
    pub address: String,
    pub network: Network,
    pub wallet_type: WalletType,
    pub wallet_set: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct UserAccountInfo {
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserResponse {
    pub id: String,
    pub wallets: Vec<WalletResponse>,
    pub social_links: Vec<SocialProvider>,
    pub account_info: UserAccountInfo,
    pub is_exported: bool,
    pub created_at: i64,
}

impl UserResponse {
    pub fn get_evm_main_address(&self) -> Option<String> {
        self.wallets
            .iter()
            .find(|w| w.network == Network::Ethereum && w.wallet_set == "Main")
            .map(|w| w.address.clone())
    }

    pub fn get_solana_main_address(&self) -> Option<String> {
        self.wallets
            .iter()
            .find(|w| w.network == Network::Solana && w.wallet_set == "Main")
            .map(|w| w.address.clone())
    }
}

impl WalletRedisClient {
    fn construct_user_key(network: Network, key: &str) -> String {
        format!("{}:{}:{}", USER_KEY_PREFIX, network, key)
    }

    fn construct_vault_key(network: Network, key: &str) -> String {
        format!("{}:{}:{}", USER_VAULT_KEY_PREFIX, network, key)
    }

    fn construct_sub_account_key(network: Network, key: &str) -> String {
        format!("{}:{}:{}", USER_SUB_ACCOUNT_KEY_PREFIX, network, key)
    }

    pub async fn exists(&self, network: Network, key: &str) -> Result<bool> {
        let key = Self::construct_user_key(network, key);
        let exists: bool = self.get_connection().exists(key).await?;
        Ok(exists)
    }

    pub async fn get(&self, network: Network, key: &str) -> Result<Option<UserResponse>> {
        let key = Self::construct_user_key(network, key);
        let user_json_str: Option<String> = self.get_connection().get(key).await?;
        match user_json_str {
            Some(s) => {
                let user: UserResponse = serde_json::from_str(&s)?;
                Ok(Some(user))
            }
            None => Ok(None),
        }
    }

    pub async fn set_user_vaults(
        &self,
        network: Network,
        user: &str,
        vaults: &[String],
    ) -> Result<()> {
        let mut pipe = redis::pipe();
        for v in vaults {
            let key = Self::construct_vault_key(network, v);
            pipe.set(key, user);
        }
        let mut conn = self.get_connection();
        let _: () = pipe.query_async(&mut conn).await?;

        Ok(())
    }

    pub async fn exists_vault(&self, network: Network, key: &str) -> Result<bool> {
        let key = Self::construct_vault_key(network, key);
        let exists: bool = self.get_connection().exists(key).await?;
        Ok(exists)
    }

    pub async fn set_user_sub_accounts(
        &self,
        network: Network,
        user: &str,
        sub_accounts: &[String],
    ) -> Result<()> {
        let mut pipe = redis::pipe();
        for v in sub_accounts {
            let key = Self::construct_sub_account_key(network, v);
            pipe.set(key, user);
        }
        let mut conn = self.get_connection();
        let _: () = pipe.query_async(&mut conn).await?;

        Ok(())
    }

    pub async fn exists_sub_acount(&self, network: Network, key: &str) -> Result<bool> {
        let key = Self::construct_sub_account_key(network, key);
        let exists: bool = self.get_connection().exists(key).await?;
        Ok(exists)
    }
}
