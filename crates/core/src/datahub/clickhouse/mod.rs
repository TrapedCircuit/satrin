pub mod lock;
pub mod migrate;

use bigdecimal::BigDecimal;

/// ClickHouse Decimal128(18) scale factor
const CH_DECIMAL_SCALE: i64 = 18;

/// Convert BigDecimal to i128 for ClickHouse Decimal128(18)
///
/// ClickHouse Decimal128(18) stores values as fixed-point integers with 18 decimal places.
/// For example: 100.5 -> 100_500000000000000000
///
/// # Panics
/// Panics if the value is too large to fit in i128 after scaling.
#[inline]
pub fn bigdecimal_to_ch_decimal128(value: &BigDecimal) -> i128 {
    use bigdecimal::ToPrimitive;
    use std::ops::{Div, Mul};

    // Get the current scale of the BigDecimal
    let (bigint, current_scale) = value.as_bigint_and_exponent();

    // Calculate how much we need to shift
    let shift = CH_DECIMAL_SCALE - current_scale;

    let scaled = if shift >= 0 {
        // Need to multiply by 10^shift
        let multiplier = bigdecimal::num_bigint::BigInt::from(10i64).pow(shift as u32);
        bigint.mul(multiplier)
    } else {
        // Need to divide by 10^(-shift) - this means we're losing precision
        let divisor = bigdecimal::num_bigint::BigInt::from(10i64).pow((-shift) as u32);
        bigint.div(divisor)
    };

    // Convert to i128
    scaled.to_i128().expect("BigDecimal value too large for Decimal128")
}

/// Convert ClickHouse Decimal128(18) (i128) back to BigDecimal
///
/// For example: 100_500000000000000000 -> 100.5
#[inline]
pub fn ch_decimal128_to_bigdecimal(value: i128) -> BigDecimal {
    BigDecimal::new(value.into(), CH_DECIMAL_SCALE)
}

#[derive(Clone)]
pub struct ClickHouseClient {
    pub(crate) client: clickhouse::Client,
}

impl ClickHouseClient {
    pub fn new(url: &str, user: &str, password: &str, database: &str) -> Self {
        Self {
            client: clickhouse::Client::default()
                .with_url(url)
                .with_user(user)
                .with_password(password)
                .with_database(database),
        }
    }

    /// Execute a raw query (for DDL statements, etc.)
    pub fn query(&self, query: &str) -> clickhouse::query::Query {
        self.client.query(query)
    }

    /// Get an inserter for batch inserts
    pub async fn insert<T: clickhouse::Row>(
        &self,
        table: &str,
    ) -> Result<clickhouse::insert::Insert<T>, clickhouse::error::Error> {
        self.client.insert(table).await
    }

    /// Health check method to verify ClickHouse connectivity
    pub async fn health_check(&self) -> anyhow::Result<()> {
        self.client.query("SELECT 1").fetch_one::<u8>().await?;
        Ok(())
    }
}
