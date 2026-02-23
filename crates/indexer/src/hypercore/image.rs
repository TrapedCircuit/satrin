//! Image download and processing for tokens and perps.
// (Includes a small in-memory cooldown to avoid hammering remote image endpoints.)

use std::{
    sync::OnceLock,
    time::{Duration, Instant},
};

use quick_cache::sync::Cache;
use satrin_core::{
    datahub::postgres::PostgresClient,
    schema::{network::hyperliquid::HyperCore, token::RawToken},
    types::Network,
};

use crate::config::Config;

pub const PERP_IMAGES_DIR: &str = "perp-images";
pub const SPOT_IMAGES_DIR: &str = "spot-images";

pub const IMAGE_DOWNLOAD_COOLDOWN: Duration = Duration::from_secs(60 * 10);

fn image_download_cooldown() -> &'static Cache<String, Instant> {
    static CACHE: OnceLock<Cache<String, Instant>> = OnceLock::new();
    CACHE.get_or_init(|| Cache::new(10000))
}

/// Returns true if the caller should attempt a download now.
///
/// This provides two behaviors:
/// - Failure cooldown: if a download failed recently, don't retry until cooldown expires.
/// - In-flight dedupe: reserve the attempt up-front, so concurrent callers won't spawn duplicates.
pub fn reserve_image_download(key: &str) -> bool {
    let cooldown = image_download_cooldown();
    if cooldown.get(key).is_some_and(|next_allowed| Instant::now() < next_allowed) {
        return false;
    }

    cooldown.insert(key.to_string(), Instant::now() + IMAGE_DOWNLOAD_COOLDOWN);
    true
}

/// Clear cooldown (typically called after a successful download).
pub fn clear_image_download_cooldown(key: &str) {
    image_download_cooldown().remove(key);
}

/// Download image and save to GCS, returns (image_path, gcs_url)
pub async fn download_image_and_save_gcs(
    symbol: &str,
    url: &str,
    sub_dir: &str,
) -> anyhow::Result<(String, String)> {
    let config = Config::get();

    // 1. Download image
    let response = reqwest::get(url)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to download from {} for {symbol}: {}", url, e))?;

    if !response.status().is_success() {
        return Err(anyhow::anyhow!(
            "Failed to download from {} for {symbol}: HTTP {}",
            url,
            response.status()
        ));
    }

    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .ok_or_else(|| anyhow::anyhow!("No content type for {symbol}"))?
        .to_str()
        .map_err(|e| anyhow::anyhow!("Failed to get content type for {symbol}: {}", e))?;

    if !content_type.starts_with("image/") {
        return Err(anyhow::anyhow!("Content type is not image: {content_type} for {symbol}"));
    }

    let ext = {
        let trimmed = content_type.trim_start_matches("image/");
        match trimmed.split('+').next() {
            Some(s) => s, // svg+xml -> svg
            _ => trimmed,
        }
        .to_string()
    };
    let data = response
        .bytes()
        .await
        .map_err(|e| anyhow::anyhow!("Failed to read response for {symbol}: {}", e))?
        .to_vec();

    // 3. Create directory structure
    let images_dir = std::path::Path::new(&config.static_dir).join(sub_dir);
    tokio::fs::create_dir_all(&images_dir).await.map_err(|e| {
        anyhow::anyhow!(
            "Failed to create perp-images directory: {}, path: {}",
            e,
            images_dir.display()
        )
    })?;

    // 4. Write image file
    let filename = format!("{}.{}", symbol, ext);
    let filepath = images_dir.join(&filename);
    tokio::fs::write(&filepath, &data).await.map_err(|e| {
        anyhow::anyhow!("Failed to write image file: {}, path: {}", e, filepath.display())
    })?;

    let image_path = format!("{sub_dir}/{filename}");
    let gcs_url = format!("{}/{}/{}", config.gcs_base_url, sub_dir, filename);
    Ok((image_path, gcs_url))
}

/// Download and update perp image
pub async fn download_and_update_perp_image(
    pg: &PostgresClient,
    perp_id: &str,
) -> anyhow::Result<()> {
    let (_, image_url) = download_image_and_save_gcs(
        perp_id,
        &format!("https://app.hyperliquid.xyz/coins/{}.svg", perp_id),
        PERP_IMAGES_DIR,
    )
    .await?;

    let asset_id = super::utils::extract_perp_symbol(perp_id);

    pg.query().update_perp_asset_image_url(HyperCore.as_str(), &asset_id, &image_url).await?;
    tracing::info!("🕸️ Updated perp info {} image url: {}", perp_id, image_url);

    Ok(())
}

/// Download and update spot image
pub async fn download_and_update_spot_image(
    pg: &PostgresClient,
    mut raw_token: RawToken,
    symbol: &str,
) -> anyhow::Result<()> {
    let (_, image_url) = download_image_and_save_gcs(
        &raw_token.symbol,
        &format!("https://app.hyperliquid.xyz/coins/{}_USDC.svg", symbol),
        SPOT_IMAGES_DIR,
    )
    .await?;

    raw_token.image_url = Some(image_url.clone());
    pg.query().upsert_token(&raw_token).await?;
    tracing::info!("🕸️ Updated spot token {} image url: {}", raw_token.symbol, image_url);

    Ok(())
}
