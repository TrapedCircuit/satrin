use reqwest::{Client, RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::time::Duration;
use thiserror::Error;

const RETRY_COUNT: usize = 3;
const SLEEP_DURATION: Duration = Duration::from_secs(1);

#[derive(Debug, Clone)]
pub struct SolscanClient {
    base_url: String,
    api_key: Option<String>,
}

#[derive(Debug, Error)]
pub enum SolscanError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Status {0}")]
    Status(StatusCode),
    #[error("Invalid page size: {0}")]
    InvalidPageSize(u32),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenTransferRecord {
    pub block_id: u64,
    pub trans_id: String,
    pub block_time: u64,
    pub activity_type: TransferActivityType,
    pub from_address: String,
    pub from_token_account: String,
    pub to_address: String,
    pub to_token_account: String,
    pub token_address: String,
    pub token_decimals: u8,
    pub amount: u64,
    pub flow: TransferFlow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TransferActivityType {
    ActivitySplTransfer,
    ActivitySplBurn,
    ActivitySplMint,
    ActivitySplCreateAccount,
    ActivitySplCloseAccount,
    ActivitySplTokenWithdrawStake,
    ActivitySplTokenSplitStake,
    ActivitySplTokenMergeStake,
    ActivitySplVoteWithdraw,
    ActivitySplSetOwnerAuthority,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferFlow {
    In,
    Out,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenHolder {
    pub address: String,
    pub amount: u64,
    pub decimals: u8,
    pub owner: String,
    pub rank: u32,
    pub value: Option<f64>,
    pub percentage: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct HoldersData {
    total: u64,
    items: Vec<TokenHolder>,
}

#[derive(Debug, Deserialize)]
struct HoldersResponse {
    data: HoldersData,
}

impl SolscanClient {
    pub fn new(base_url: String) -> Self {
        Self { base_url, api_key: None }
    }

    pub fn with_api_key(base_url: String, api_key: String) -> Self {
        Self { base_url, api_key: Some(api_key) }
    }

    fn client(&self) -> Client {
        Client::new()
    }

    fn add_auth(&self, req: RequestBuilder) -> RequestBuilder {
        match &self.api_key {
            Some(key) => req.header("token", key),
            None => req,
        }
    }

    async fn send<T: DeserializeOwned>(&self, req: RequestBuilder) -> Result<T, SolscanError> {
        let resp = self.add_auth(req).send().await?;
        if resp.status().is_success() {
            Ok(resp.json().await?)
        } else {
            Err(SolscanError::Status(resp.status()))
        }
    }

    async fn send_with_retry<T: DeserializeOwned>(
        &self,
        req: RequestBuilder,
    ) -> Result<T, SolscanError> {
        let mut last_err = None;
        for attempt in 0..=RETRY_COUNT {
            match self.send(req.try_clone().unwrap()).await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    if attempt < RETRY_COUNT {
                        tracing::warn!("Retry {}/{}: {e}", attempt + 1, RETRY_COUNT);
                        tokio::time::sleep(SLEEP_DURATION).await;
                    }
                    last_err = Some(e);
                }
            }
        }
        Err(last_err.unwrap())
    }

    pub async fn get_account_transfers(
        &self,
        address: &str,
        from_time: u64,
    ) -> Result<Vec<TokenTransferRecord>, SolscanError> {
        const PAGE_SIZE: usize = 100;
        let url = format!("{}/v2.0/account/transfer", self.base_url);
        let mut all = Vec::new();

        for page in 1.. {
            #[derive(Deserialize)]
            struct Resp {
                data: Vec<TokenTransferRecord>,
            }

            let req = self.client().get(&url).query(&[
                ("address", address),
                ("activity_type[]", "ACTIVITY_SPL_TRANSFER"),
                ("from_time", &from_time.to_string()),
                ("exclude_amount_zero", "true"),
                ("page", &page.to_string()),
                ("page_size", &PAGE_SIZE.to_string()),
                ("sort_by", "block_time"),
                ("sort_order", "asc"),
            ]);

            let resp: Resp = self.send_with_retry(req).await?;
            let count = resp.data.len();
            all.extend(resp.data);

            if count < PAGE_SIZE {
                break;
            }
        }

        Ok(all)
    }

    pub async fn get_token_holders(
        &self,
        token_mint: &str,
        page: u32,
        page_size: u32,
        from_amount: Option<u64>,
        to_amount: Option<u64>,
    ) -> Result<(Vec<TokenHolder>, u64), SolscanError> {
        if ![10, 20, 30, 40].contains(&page_size) {
            return Err(SolscanError::InvalidPageSize(page_size));
        }

        let url = format!("{}/v2.0/token/holders", self.base_url);
        let mut query = vec![
            ("address", token_mint.to_string()),
            ("page", page.to_string()),
            ("page_size", page_size.to_string()),
        ];
        if let Some(a) = from_amount {
            query.push(("from_amount", a.to_string()));
        }
        if let Some(a) = to_amount {
            query.push(("to_amount", a.to_string()));
        }

        let req = self.client().get(&url).query(&query);
        let resp: HoldersResponse = self.send(req).await?;

        Ok((resp.data.items, resp.data.total))
    }

    pub async fn get_all_token_holders(
        &self,
        token_mint: &str,
        from_amount: Option<u64>,
        to_amount: Option<u64>,
    ) -> Result<Vec<TokenHolder>, SolscanError> {
        const PAGE_SIZE: u32 = 40;
        let mut all = Vec::new();
        let mut page = 1;

        loop {
            let (holders, _) =
                self.get_token_holders(token_mint, page, PAGE_SIZE, from_amount, to_amount).await?;
            let count = holders.len();
            all.extend(holders);

            if count < PAGE_SIZE as usize {
                break;
            }
            page += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        Ok(all)
    }

    pub async fn get_token_holder_count(&self, token_mint: &str) -> Result<u64, SolscanError> {
        let (_, total) = self.get_token_holders(token_mint, 1, 10, None, None).await?;
        Ok(total)
    }
}
