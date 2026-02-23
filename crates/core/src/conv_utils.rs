pub fn to_ui_amount(amount: u64, decimals: u8) -> f64 {
    amount as f64 / (10_u64.pow(decimals as u32) as f64)
}

pub fn from_ui_amount(amount: f64, decimals: u8) -> u64 {
    (amount * (10_u64.pow(decimals as u32) as f64)) as u64
}
