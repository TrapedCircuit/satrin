//! Utility functions for the Hypercore indexer.

// /// Normalize spot token symbol for external API queries
// pub fn normalize_spot_symbol_for_query(token_meta: &TokenMetadata) -> Option<String> {
//     if token_meta.name.starts_with("Unit ") {
//         return Some(token_meta.symbol.trim_start_matches("U").to_string());
//     }

//     if matches!(token_meta.symbol.as_str(), "HPEPE" | "HPENGU") {
//         return Some(token_meta.symbol.trim_start_matches("H").to_string());
//     }

//     None
// }

/// Extract perp symbol from perp id (HIP-3 compatible).
pub fn extract_perp_symbol(perp_id: &str) -> String {
    if let Some((_, symbol)) = perp_id.split_once(':') {
        symbol.to_owned()
    } else {
        perp_id.to_owned()
    }
}

/// Extract exchange and symbol from perp id (HIP-3 compatible).
pub fn extract_exchange_and_symbol(perp_id: &str) -> (String, String) {
    if let Some((exchange, symbol)) = perp_id.split_once(':') {
        (exchange.to_owned(), symbol.to_owned())
    } else {
        (String::from("hyperliquid"), perp_id.to_owned()) // "" = legacy
    }
}
