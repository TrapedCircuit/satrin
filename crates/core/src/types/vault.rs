use crate::types::Network;

pub trait Vault {
    type Network: Network;

    fn network(&self) -> Self::Network;

    fn name(&self) -> &str;

    fn description(&self) -> &str;

    fn leader(&self) -> &str;

    fn vault_address(&self) -> &str;

    fn additional_info(&self) -> &serde_json::Value;

    fn create_time(&self) -> u64;
}
