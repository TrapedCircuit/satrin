use crate::types::deserialize_string_to_f64;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MiscEvent {
    pub time: chrono::NaiveDateTime,
    pub hash: String,
    pub inner: MiscEventInner,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MiscEventInner {
    CDeposit(CDeposit),
    Delegation(Delegation),
    CWithdrawal(CWithdrawal),
    ValidatorRewards(ValidatorRewards),
    Funding(Value),
    LedgerUpdate(LedgerUpdate),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CDeposit {
    pub user: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]

pub struct Delegation {
    pub user: String,
    pub validator: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
    pub is_undelegate: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CWithdrawal {
    pub user: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
    pub is_finalized: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidatorRewards {
    pub validator_to_reward: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Funding {
    pub coin: String,
    pub usdc: f64,
    pub szi: f64,
    pub funding_rate: f64,
    pub n_samples: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerUpdate {
    pub users: Vec<String>,
    pub delta: LedgerDelta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum LedgerDelta {
    Withdraw(Withdraw),
    Deposit(Deposit),
    VaultCreate(VaultCreate),
    VaultDeposit(VaultDeposit),
    VaultWithdraw(VaultWithdraw),
    VaultDistribution(VaultDistribution),
    VaultLeaderCommission(VaultLeaderCommission),
    Liquidation(Liquidation),
    InternalTransfer(InternalTransfer),
    SubAccountTransfer(SubAccountTransfer),
    SpotTransfer(SpotTransfer),
    SpotGenesis(SpotGenesis),
    RewardsClaim(RewardsClaim),
    AccountActivationGas(AccountActivationGas),
    PerpDexClassTransfer(PerpDexClassTransfer),
    DeployGasAuction(DeployGasAuction),
    AccountClassTransfer(AccountClassTransfer),
    CStakingTransfer(CStakingTransfer),
    Send(Send),
    ActivateDexAbstraction(ActivateDexAbstraction),
    BorrowLend(BorrowLend),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivateDexAbstraction {
    pub dex: String,
    pub token: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountClassTransfer {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
    pub to_perp: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Withdraw {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
    pub nonce: Option<u64>,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub fee: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deposit {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultCreate {
    pub vault: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub fee: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultDeposit {
    pub vault: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultWithdraw {
    pub vault: String,
    pub user: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub requested_usd: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub commission: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub closing_cost: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub basis: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub net_withdrawn_usd: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CStakingTransfer {
    pub token: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
    pub is_deposit: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultDistribution {
    pub vault: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultLeaderCommission {
    pub user: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Liquidation {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub liquidated_ntl_pos: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub account_value: f64,
    pub leverage_type: String,
    pub liquidated_positions: Vec<LiquidatedPosition>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiquidatedPosition {
    pub coin: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub szi: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InternalTransfer {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
    pub user: String,
    pub destination: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub fee: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubAccountTransfer {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc: f64,
    pub user: String,
    pub destination: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotTransfer {
    pub token: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc_value: f64,
    pub user: String,
    pub destination: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub fee: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub native_token_fee: f64,
    pub nonce: Option<u64>,
    pub fee_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Send {
    pub user: String,
    pub destination: String,
    pub source_dex: String,
    pub destination_dex: String,
    pub token: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub usdc_value: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub fee: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub native_token_fee: f64,
    pub nonce: u64,
    pub fee_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotGenesis {
    pub token: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RewardsClaim {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountActivationGas {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PerpDexClassTransfer {
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
    pub token: String,
    pub dex: String,
    pub to_perp: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeployGasAuction {
    pub token: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BorrowLend {
    pub token: String,
    pub operation: String,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub amount: f64,
    #[serde(deserialize_with = "deserialize_string_to_f64")]
    pub interest_amount: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_misc_event_deserialization() {
        let json = r#"
        {
            "time": "2025-01-01T00:00:00.000000000",
            "hash": "0x123456789abcdef",
            "inner": {
                "CDeposit": {
                    "user": "0x557dd46ee1071247c71672aad915921222f4c3ce",
                    "amount": 100.5
                }
            }
        }"#;

        let event: MiscEvent = serde_json::from_str(json).unwrap();
        println!("{:?}", event);

        match event.inner {
            MiscEventInner::CDeposit(deposit) => {
                assert_eq!(deposit.user, "0x557dd46ee1071247c71672aad915921222f4c3ce");
                assert_eq!(deposit.amount, 100.5);
            }
            _ => panic!("Expected CDeposit variant"),
        }
    }

    #[test]
    fn test_real_misc_hyperblock_deserialization() {
        let json = r#"
        {
            "local_time": "2025-09-01T02:37:56.538362561",
            "block_time": "2025-09-01T02:18:12.870307713",
            "block_number": 715687438,
            "events": [
                {
                    "time": "2025-09-01T02:18:12.870307713",
                    "hash": "0xb96b93bc697e51b1bae5042aa8860e0202c100a2047170835d343f0f28722b9c",
                    "inner": {
                        "LedgerUpdate": {
                            "users": ["0x7c4399a2e5752a57703391da290ce684c12ecb43", "0xcf1743e3980ec2ba2a54cb5e02c16b386d5cf984"],
                            "delta": {
                                "type": "spotTransfer",
                                "token": "UETH",
                                "amount": "5517.3291864",
                                "usdcValue": "24242040.979203999",
                                "user": "0x7c4399a2e5752a57703391da290ce684c12ecb43",
                                "destination": "0xcf1743e3980ec2ba2a54cb5e02c16b386d5cf984",
                                "fee": "0.0",
                                "nativeTokenFee": "0.0",
                                "nonce": 1756693083854,
                                "feeToken": ""
                            }
                        }
                    }
                }
            ]
        }"#;

        let block: crate::types::block::HyperBlock<MiscEvent> = serde_json::from_str(json).unwrap();
        println!("{:?}", block);

        assert_eq!(block.events.len(), 1);
        assert_eq!(block.block_number, 715687438);

        match &block.events[0].inner {
            MiscEventInner::LedgerUpdate(ledger_update) => {
                assert_eq!(ledger_update.users.len(), 2);
                assert_eq!(ledger_update.users[0], "0x7c4399a2e5752a57703391da290ce684c12ecb43");

                match &ledger_update.delta {
                    LedgerDelta::SpotTransfer(spot_transfer) => {
                        assert_eq!(spot_transfer.token, "UETH");
                        assert_eq!(spot_transfer.amount, 5517.3291864);
                        assert_eq!(spot_transfer.nonce, Some(1756693083854));
                        assert_eq!(spot_transfer.fee_token, "");
                    }
                    _ => panic!("Expected SpotTransfer variant"),
                }
            }
            _ => panic!("Expected LedgerUpdate variant"),
        }
    }

    #[test]
    fn test_second_real_misc_hyperblock_deserialization() {
        let json = r#"
        {
            "local_time": "2025-09-01T10:59:56.357523762",
            "block_time": "2025-09-01T10:59:56.247857578",
            "block_number": 716076535,
            "events": [
                {
                    "time": "2025-09-01T10:59:56.247857578",
                    "hash": "0xa53d4a107d5322f5a6b7042aae75f702016200f6185641c74905f5633c56fce0",
                    "inner": {
                        "LedgerUpdate": {
                            "users": ["0xe4131d2d521cdc5d8dd242a68133db069206a2a7", "0x250cf90f1428944a6681552f0e7f13661f2c02a6"],
                            "delta": {
                                "type": "spotTransfer",
                                "token": "UETH",
                                "amount": "0.369704043",
                                "usdcValue": "1629.655421",
                                "user": "0xe4131d2d521cdc5d8dd242a68133db069206a2a7",
                                "destination": "0x250cf90f1428944a6681552f0e7f13661f2c02a6",
                                "fee": "1.0",
                                "nativeTokenFee": "0.0",
                                "nonce": 1756749678135,
                                "feeToken": "USDC"
                            }
                        }
                    }
                }
            ]
        }"#;

        let block: crate::types::block::HyperBlock<MiscEvent> = serde_json::from_str(json).unwrap();
        println!("{:?}", block);

        assert_eq!(block.events.len(), 1);
        assert_eq!(block.block_number, 716076535);

        match &block.events[0].inner {
            MiscEventInner::LedgerUpdate(ledger_update) => {
                assert_eq!(ledger_update.users.len(), 2);
                assert_eq!(ledger_update.users[0], "0xe4131d2d521cdc5d8dd242a68133db069206a2a7");

                match &ledger_update.delta {
                    LedgerDelta::SpotTransfer(spot_transfer) => {
                        assert_eq!(spot_transfer.token, "UETH");
                        assert_eq!(spot_transfer.amount, 0.369704043);
                        assert_eq!(spot_transfer.usdc_value, 1629.655421);
                        assert_eq!(spot_transfer.fee, 1.0);
                        assert_eq!(spot_transfer.fee_token, "USDC");
                        assert_eq!(spot_transfer.nonce, Some(1756749678135));
                    }
                    _ => panic!("Expected SpotTransfer variant"),
                }
            }
            _ => panic!("Expected LedgerUpdate variant"),
        }
    }

    #[test]
    fn test_borrow_lend_deserialization() {
        let json = r#"
        {
            "local_time": "2026-01-06T08:10:35.278608738",
            "block_time": "2026-01-06T08:10:35.166944996",
            "block_number": 852547054,
            "events": [
                {
                    "time": "2026-01-06T08:10:35.166944996",
                    "hash": "0x3dc80f6afd5b3b8b3f410432d0d5ee02014f0050985e5a5de190babdbc5f1575",
                    "inner": {
                        "LedgerUpdate": {
                            "users": ["0x8a62c684dc394659688e01fb9e6bf7fe715af22b"],
                            "delta": {
                                "type": "borrowLend",
                                "token": "USDC",
                                "operation": "withdraw",
                                "amount": "200.0",
                                "interestAmount": "0.00115998"
                            }
                        }
                    }
                }
            ]
        }"#;

        let block: crate::types::block::HyperBlock<MiscEvent> = serde_json::from_str(json).unwrap();
        println!("{:?}", block);

        assert_eq!(block.events.len(), 1);
        assert_eq!(block.block_number, 852547054);

        match &block.events[0].inner {
            MiscEventInner::LedgerUpdate(ledger_update) => {
                assert_eq!(ledger_update.users.len(), 1);
                assert_eq!(ledger_update.users[0], "0x8a62c684dc394659688e01fb9e6bf7fe715af22b");

                match &ledger_update.delta {
                    LedgerDelta::BorrowLend(borrow_lend) => {
                        assert_eq!(borrow_lend.token, "USDC");
                        assert_eq!(borrow_lend.operation, "withdraw");
                        assert_eq!(borrow_lend.amount, 200.0);
                        assert_eq!(borrow_lend.interest_amount, 0.00115998);
                    }
                    _ => panic!("Expected BorrowLend variant"),
                }
            }
            _ => panic!("Expected LedgerUpdate variant"),
        }
    }
}
