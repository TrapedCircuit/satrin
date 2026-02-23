pub mod action;
pub mod update_leverage;

use alloy::primitives::Address;
use serde::{Deserialize, Serialize};
use std::str::FromStr;

use crate::types::{
    BatchableBlock,
    actions::action::{SignedAction, SignedActionResp},
};

#[derive(Debug, Clone)]
pub struct AbciBlock {
    pub time: chrono::NaiveDateTime,
    pub signed_action: Vec<SignedAction>,
    pub responses: Vec<SignedActionResp>,
    pub round: u64,
    pub parent_round: u64,
    pub hardfork: Hardfork,
    pub proposer: Address,
}

impl<'de> Deserialize<'de> for AbciBlock {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error;

        #[derive(Deserialize)]
        struct Wrapper {
            abci_block: AbciBlockRaw,
            resps: Resps,
        }

        #[derive(Deserialize)]
        struct AbciBlockRaw {
            time: String,
            signed_action_bundles: Vec<(String, SignedActionBundle)>,
            round: u64,
            parent_round: u64,
            hardfork: Hardfork,
            proposer: Address,
        }

        #[derive(Deserialize)]
        struct SignedActionBundle {
            signed_actions: Vec<SignedAction>,
        }

        #[derive(Deserialize)]
        struct Resps {
            #[serde(rename = "Full")]
            full: Vec<(String, Vec<SignedActionResp>)>,
        }

        let wrapper = Wrapper::deserialize(deserializer)?;

        let time =
            chrono::NaiveDateTime::parse_from_str(&wrapper.abci_block.time, "%Y-%m-%dT%H:%M:%S%.f")
                .map_err(|e| Error::custom(format!("Failed to parse time: {}", e)))?;

        let total_actions: usize = wrapper
            .abci_block
            .signed_action_bundles
            .iter()
            .map(|(_, bundle)| bundle.signed_actions.len())
            .sum();
        let mut signed_action = Vec::with_capacity(total_actions);
        for (_, bundle) in wrapper.abci_block.signed_action_bundles {
            signed_action.extend(bundle.signed_actions);
        }

        let total_resps: usize = wrapper.resps.full.iter().map(|(_, resps)| resps.len()).sum();
        let mut responses = Vec::with_capacity(total_resps);
        for (_, resps) in wrapper.resps.full {
            responses.extend(resps);
        }

        Ok(AbciBlock {
            time,
            signed_action,
            responses,
            round: wrapper.abci_block.round,
            parent_round: wrapper.abci_block.parent_round,
            hardfork: wrapper.abci_block.hardfork,
            proposer: wrapper.abci_block.proposer,
        })
    }
}

impl FromStr for AbciBlock {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        serde_json::from_str(s).map_err(Into::into)
    }
}

impl BatchableBlock for AbciBlock {
    fn batch_from_bytes(data: &mut [u8]) -> (Vec<Self>, usize) {
        let per_block_size = 1024 * 1024;
        let estimated_blocks = data.len() / per_block_size;
        let mut blocks = Vec::with_capacity(estimated_blocks);
        let mut bytes_consumed = 0;

        // Collect all newline positions first using SIMD-accelerated search
        let newline_positions: Vec<usize> = memchr::memchr_iter(b'\n', data).collect();

        let mut start = 0;
        for &newline_pos in &newline_positions {
            if newline_pos > start {
                match simd_json::from_slice::<Self>(&mut data[start..newline_pos]) {
                    Ok(block) => {
                        blocks.push(block);
                    }
                    Err(e) => {
                        tracing::warn!("error parsing block: {}", e);
                    }
                }
            }
            bytes_consumed = newline_pos + 1;
            start = newline_pos + 1;
        }

        (blocks, bytes_consumed)
    }

    fn block_number(&self) -> u64 {
        self.round
    }
}

#[derive(Copy, Debug, Clone, Serialize, Deserialize)]
pub struct Hardfork {
    pub version: u64,
    pub round: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_abci_block_deserialize() {
        let json_str = std::fs::read_to_string("src/types/actions/abci_block.json")
            .expect("Failed to read test JSON file");

        let abci_block: AbciBlock =
            serde_json::from_str(&json_str).expect("Failed to deserialize AbciBlock");

        // Basic assertions
        println!("✅ Deserialization successful!");
        println!("Time: {}", abci_block.time);
        println!("Round: {}", abci_block.round);
        println!("Parent Round: {}", abci_block.parent_round);
        println!("Proposer: {:?}", abci_block.proposer);
        println!(
            "Hardfork - version: {}, round: {}",
            abci_block.hardfork.version, abci_block.hardfork.round
        );
        println!("Signed Actions count: {}", abci_block.signed_action.len());
        println!("Action Responses count: {}", abci_block.responses.len());

        assert_eq!(abci_block.round, 1094469883);
        assert_eq!(abci_block.parent_round, 1094469882);
        assert_eq!(abci_block.hardfork.version, 69);
        assert_eq!(abci_block.hardfork.round, 1091072071);
        assert!(!abci_block.signed_action.is_empty(), "Should have signed actions");
        assert!(!abci_block.responses.is_empty(), "Should have action responses");

        // Check first action
        if let Some(first_action) = abci_block.signed_action.first() {
            println!("\nFirst action:");
            println!("  Nonce: {}", first_action.nonce);
            println!("  Vault Address: {:?}", first_action.vault_address);

            use crate::types::actions::action::Action;
            match &first_action.action {
                Action::UpdateLeverage(ul) => {
                    println!("  Type: UpdateLeverage");
                    println!("  Asset: {}", ul.asset);
                }
                Action::Other(val) => {
                    println!(
                        "  Type: Other ({})",
                        val.get("type").and_then(|v| v.as_str()).unwrap_or("unknown")
                    );
                }
            }
        }

        // Check first response
        if let Some(first_resp) = abci_block.responses.first() {
            println!("\nFirst response:");
            println!("  User: {:?}", first_resp.user);
            println!("  Status: {}", first_resp.res.status);
            if first_resp.res.status == "err" {
                println!("  Error response: {:?}", first_resp.res.response);
            }
        }
    }
}
