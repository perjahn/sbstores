use std::{
    collections::{BTreeMap, HashMap},
    env, fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use futures::{StreamExt, stream};
use reqwest::{Client, Url, header::SET_COOKIE};
use serde::{Deserialize, Serialize};

const DEFAULT_URL: &str =
    "https://www.systembolaget.se/sortiment/vin/mousserande-vin/frankrike/champagne/";
const API_BASE: &str = "https://api-extern.systembolaget.se/sb-api-ecommerce";
const DEFAULT_API_KEY: &str = "";
const SEARCH_SIZE: usize = 30;

#[derive(Clone, Debug, Deserialize)]
struct Store {
    #[serde(rename = "siteId")]
    site_id: String,
    #[serde(rename = "displayName")]
    display_name: String,
    alias: Option<String>,
    city: String,
    county: Option<String>,
    #[serde(rename = "openingHours")]
    opening_hours: Vec<OpeningHours>,
}

#[derive(Clone, Debug, Deserialize)]
struct OpeningHours {
    date: String,
    #[serde(rename = "openFrom")]
    open_from: Option<String>,
    #[serde(rename = "openTo")]
    open_to: Option<String>,
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SearchResponse {
    metadata: SearchMetadata,
    products: Vec<Product>,
}

#[derive(Debug, Deserialize)]
struct SearchMetadata {
    #[serde(rename = "totalPages")]
    total_pages: usize,
}

#[derive(Clone, Debug, Deserialize)]
struct Product {
    #[serde(rename = "productId")]
    product_id: String,
    #[serde(rename = "productNameBold")]
    product_name_bold: String,
    #[serde(rename = "productNameThin")]
    product_name_thin: Option<String>,
    price: f64,
    volume: f64,
    vintage: Option<String>,
    #[serde(rename = "categoryLevel3")]
    category_level3: Option<String>,
    images: Option<Vec<ProductImage>>,
}

#[derive(Clone, Debug, Deserialize)]
struct ProductImage {
    #[serde(rename = "imageUrl")]
    image_url: String,
}

#[derive(Debug, Deserialize)]
struct StockResponse {
    stock: Option<i64>,
}

#[derive(Serialize)]
struct TgmCookie {
    state: TgmState,
    version: u8,
}

#[derive(Serialize)]
struct TgmState {
    option: &'static str,
    #[serde(rename = "optionOnline")]
    option_online: Option<()>,
    #[serde(rename = "latestAgentIds")]
    latest_agent_ids: Vec<String>,
    #[serde(rename = "latestStoreIds")]
    latest_store_ids: Vec<String>,
    #[serde(rename = "latestPostalCodes")]
    latest_postal_codes: Vec<String>,
}

#[derive(Clone)]
struct AppConfig {
    cookies_file: String,
    output_file: String,
    url: String,
    api_key: String,
    cache_dir: PathBuf,
    clear_cache: bool,
}

impl AppConfig {
    fn from_args() -> Result<Self> {
        let args: Vec<String> = env::args().collect();
        if args.iter().any(|arg| arg == "--help" || arg == "-h") {
            println!(
                "Usage: sbstores [--clear-cache] [cookies.txt [output.html]]\n\
                 Optional environment variable: SYSBOLAGET_API_KEY"
            );
            std::process::exit(0);
        }
        let clear_cache = args.iter().any(|arg| arg == "--clear-cache");
        let positional: Vec<&String> = args
            .iter()
            .skip(1)
            .filter(|arg| arg.as_str() != "--clear-cache")
            .collect();
        let cache_dir = dirs::cache_dir()
            .context("could not determine OS cache directory")?
            .join("sbstores");
        Ok(Self {
            cookies_file: positional
                .first()
                .map(|arg| (*arg).clone())
                .unwrap_or_else(|| "cookies.txt".into()),
            output_file: positional
                .get(1)
                .map(|arg| (*arg).clone())
                .unwrap_or_else(|| "champagne_matrix.html".into()),
            url: env::var("SYSBOLAGET_URL").unwrap_or_else(|_| DEFAULT_URL.into()),
            api_key: env::var("SYSBOLAGET_API_KEY").unwrap_or_else(|_| DEFAULT_API_KEY.into()),
            cache_dir,
            clear_cache,
        })
    }
}

#[derive(Debug, Deserialize)]
struct StoreSearchResponse {
    #[serde(rename = "siteSearchResults")]
    stores: Vec<Store>,
}

async fn fetch_stores(client: &Client, api_key: &str, cache_dir: &Path) -> Result<Vec<Store>> {
    let url = format!("{API_BASE}/v1/sitesearch/site/");
    let body = cached_get_text(client, cache_dir, &url, Some(api_key), None, None).await?;
    let response: StoreSearchResponse =
        serde_json::from_str(&body).context("invalid store search response")?;
    Ok(response.stores)
}

fn cache_key(url: &str, cookie: Option<&str>) -> String {
    let mut bytes = url.as_bytes().to_vec();
    if let Some(cookie) = cookie {
        bytes.push(0);
        bytes.extend_from_slice(cookie.as_bytes());
    }
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

fn cache_path(cache_dir: &Path, url: &str, cookie: Option<&str>) -> PathBuf {
    cache_dir.join(format!("{}.json", cache_key(url, cookie)))
}

fn read_cache(cache_dir: &Path, url: &str, cookie: Option<&str>) -> Option<String> {
    let path = cache_path(cache_dir, url, cookie);
    match fs::read_to_string(path) {
        Ok(value) => Some(value),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            eprintln!("Warning: failed to read cache: {error}");
            None
        }
    }
}

fn write_cache(cache_dir: &Path, url: &str, cookie: Option<&str>, value: &str) -> Result<()> {
    fs::create_dir_all(cache_dir)
        .with_context(|| format!("failed to create cache directory {}", cache_dir.display()))?;
    fs::write(cache_path(cache_dir, url, cookie), value)
        .with_context(|| format!("failed to write cache for {url}"))
}

async fn cached_get_text(
    client: &Client,
    cache_dir: &Path,
    url: &str,
    api_key: Option<&str>,
    cookie: Option<&str>,
    referer: Option<&str>,
) -> Result<String> {
    if let Some(value) = read_cache(cache_dir, url, cookie) {
        return Ok(value);
    }

    let mut request = client.get(url);
    if let Some(api_key) = api_key {
        request = request.header("Ocp-Apim-Subscription-Key", api_key);
    }
    if let Some(cookie) = cookie {
        request = request.header("Cookie", cookie);
    }
    if let Some(referer) = referer {
        request = request.header("Referer", referer);
    }
    let response = request.send().await?;
    let status = response.status();
    let body = response.text().await?;
    if !status.is_success() {
        bail!("request to {url} returned {status}: {body}");
    }
    write_cache(cache_dir, url, cookie, &body)?;
    Ok(body)
}

fn parse_cookies(path: &Path) -> Result<HashMap<String, String>> {
    let text =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let lines: Vec<&str> = text.lines().map(str::trim).collect();
    let mut cookies = HashMap::new();
    let mut index = 0;

    while index + 1 < lines.len() {
        let name = lines[index];
        let value = lines[index + 1];
        if name.is_empty() {
            index += 1;
            continue;
        }
        if value.is_empty() {
            index += 2;
            continue;
        }
        if name == "systembolaget.tgm" && value.starts_with('{') {
            cookies.insert(name.to_string(), value.to_string());
        } else {
            cookies.insert(name.to_string(), value.to_string());
        }
        index += 2;
    }

    cookies.remove("systembolaget.tgm");
    Ok(cookies)
}

async fn resolve_genesys_user_id(
    client: &Client,
    cache_dir: &Path,
    target_url: &str,
) -> Result<String> {
    let cache_file = cache_dir.join("genesys_user_id.json");
    if let Ok(value) = fs::read_to_string(&cache_file) {
        if let Ok(value) = serde_json::from_str::<String>(&value) {
            return Ok(value);
        }
    }

    let response = client
        .get(target_url)
        .send()
        .await
        .with_context(|| format!("failed to resolve genesys_user_id from {target_url}"))?;
    for cookie in response.headers().get_all(SET_COOKIE) {
        let cookie = cookie
            .to_str()
            .with_context(|| "invalid Set-Cookie header")?;
        if let Some(value) = cookie.strip_prefix("systembolaget.genesys_user_id=") {
            let value = value.split(';').next().unwrap_or_default();
            if !value.is_empty() {
                fs::create_dir_all(cache_dir)?;
                fs::write(&cache_file, serde_json::to_string(value)?)?;
                return Ok(value.to_string());
            }
        }
    }

    let address = client
        .get("https://api.ipify.org")
        .send()
        .await
        .context("failed to resolve public IP address")?
        .error_for_status()?
        .text()
        .await
        .context("failed to read public IP address")?;
    let address = address.trim();
    if address.is_empty() {
        bail!("public IP address response was empty");
    }
    fs::create_dir_all(cache_dir)?;
    fs::write(&cache_file, serde_json::to_string(address)?)?;
    Ok(address.to_string())
}

fn cookie_header(static_cookies: &HashMap<String, String>, store_id: &str) -> Result<String> {
    let mut cookies = static_cookies.clone();
    let tgm = TgmCookie {
        state: TgmState {
            option: "in_store",
            option_online: None,
            latest_agent_ids: vec![],
            latest_store_ids: vec![store_id.to_string()],
            latest_postal_codes: vec![],
        },
        version: 0,
    };
    let tgm = serde_json::to_string(&tgm)?;
    cookies.insert("systembolaget.tgm".into(), percent_encode(&tgm));

    let mut entries: Vec<_> = cookies.into_iter().collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(entries
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("; "))
}

fn percent_encode(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(char::from(byte));
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

async fn fetch_search_page(
    client: &Client,
    api_key: &str,
    cache_dir: &Path,
    base_url: &str,
    store_id: &str,
    cookies: &HashMap<String, String>,
    page: usize,
) -> Result<SearchResponse> {
    let mut url = Url::parse(&format!("{API_BASE}/v2/productsearch/search"))?;
    url.query_pairs_mut()
        .append_pair("page", &page.to_string())
        .append_pair("size", &SEARCH_SIZE.to_string())
        .append_pair("categoryLevel1", "Vin")
        .append_pair("categoryLevel2", "Mousserande vin")
        .append_pair("country", "Frankrike")
        .append_pair("originLevel1", "Champagne")
        .append_pair("storeId", store_id)
        .append_pair("isInStoreAssortmentSearch", "true");

    let cookie = cookie_header(cookies, store_id)?;
    let body = cached_get_text(
        client,
        cache_dir,
        url.as_str(),
        Some(api_key),
        Some(&cookie),
        Some(base_url),
    )
    .await
    .with_context(|| format!("search request failed for store {store_id}, page {page}"))?;
    serde_json::from_str(&body)
        .with_context(|| format!("invalid search response for store {store_id}"))
}

async fn fetch_store_products(
    client: &Client,
    api_key: &str,
    cache_dir: &Path,
    base_url: &str,
    store_id: &str,
    cookies: &HashMap<String, String>,
) -> Result<Vec<Product>> {
    let first =
        fetch_search_page(client, api_key, cache_dir, base_url, store_id, cookies, 1).await?;
    let total_pages = first.metadata.total_pages.max(1);
    let mut products = first.products;
    for page in 2..=total_pages {
        products.extend(
            fetch_search_page(
                client, api_key, cache_dir, base_url, store_id, cookies, page,
            )
            .await?
            .products,
        );
    }
    Ok(products)
}

async fn fetch_stock(
    client: &Client,
    api_key: &str,
    cache_dir: &Path,
    base_url: &str,
    store_id: &str,
    product_id: &str,
    cookies: &HashMap<String, String>,
) -> Result<i64> {
    let url = format!("{API_BASE}/v1/stockbalance/store/{store_id}/{product_id}");
    let cookie = cookie_header(cookies, store_id)?;
    let body = cached_get_text(
        client,
        cache_dir,
        &url,
        Some(api_key),
        Some(&cookie),
        Some(base_url),
    )
    .await
    .with_context(|| format!("stock request failed for store {store_id}, product {product_id}"))?;
    let stock: StockResponse = serde_json::from_str(&body)
        .with_context(|| format!("invalid stock response for store {store_id}"))?;
    Ok(stock.stock.unwrap_or(0))
}

fn product_name(product: &Product) -> String {
    match &product.product_name_thin {
        Some(thin) if !thin.is_empty() => format!("{} {}", product.product_name_bold, thin),
        _ => product.product_name_bold.clone(),
    }
}

fn swedish_sort_key(value: &str) -> String {
    value
        .to_lowercase()
        .chars()
        .map(|character| match character {
            'á' | 'à' | 'â' => 'a',
            'é' | 'è' | 'ê' => 'e',
            'í' | 'ì' | 'î' => 'i',
            'ó' | 'ò' | 'ô' => 'o',
            'ú' | 'ù' | 'û' => 'u',
            'ç' => 'c',
            'å' => '\u{7b}',
            'ä' => '\u{7c}',
            'ö' => '\u{7d}',
            other => other,
        })
        .collect()
}

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn title_case(value: &str) -> String {
    let mut result = String::new();
    let mut capitalize = true;
    for character in value.chars() {
        if character.is_whitespace() {
            result.push(character);
            capitalize = true;
        } else if capitalize {
            result.extend(character.to_uppercase());
            capitalize = false;
        } else {
            result.extend(character.to_lowercase());
        }
    }
    result
}

fn render_html(
    stores: &[Store],
    products: &[(
        String,
        (
            String,
            f64,
            f64,
            Option<String>,
            Option<String>,
            Option<String>,
        ),
    )],
    matrix: &HashMap<(String, String), i64>,
) -> String {
    let mut stores = stores.to_vec();
    stores.sort_by(|store_a, store_b| {
        let total_a = products
            .iter()
            .map(|(product_id, _)| {
                matrix
                    .get(&(store_a.site_id.clone(), product_id.clone()))
                    .copied()
                    .unwrap_or(0)
            })
            .sum::<i64>();
        let total_b = products
            .iter()
            .map(|(product_id, _)| {
                matrix
                    .get(&(store_b.site_id.clone(), product_id.clone()))
                    .copied()
                    .unwrap_or(0)
            })
            .sum::<i64>();
        total_b.cmp(&total_a)
    });

    let mut html = String::from(
        "<html lang=\"sv\"><head><meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>Champagne - lager per butik</title>\n\
         <style>\n\
         body{font-family:system-ui,sans-serif;margin:1.5rem}\
         table{border-collapse:collapse}\
         th,td{border:1px solid #777;padding:0;text-align:center;white-space:normal}\
         th:first-child,td:first-child{text-align:left}\
         td:first-child{width:max-content;min-width:max-content}\
         th{background:#eee;position:sticky;top:0;cursor:pointer;user-select:none}\
         td.available{background:#b7e1cd}\
         td.unavailable{background:#f4cccc}\
         td[data-tooltip-image]{cursor:help}\
         #bottle-tooltip{position:fixed;pointer-events:none;z-index:1000;display:none;background:white;border:1px solid #777;padding:.25rem;box-shadow:0 2px 8px #0005}\
         #bottle-tooltip img{display:block;max-width:200px;max-height:300px}\n\
         </style></head><body>\n<h1>Champagne - lager per butik</h1>\n\
         <label for=\"city-filter\">City:</label> <select id=\"city-filter\" autocomplete=\"off\"><option value=\"all\">All</option>",
    );

    let city_counts = stores
        .iter()
        .fold(HashMap::<&str, usize>::new(), |mut counts, store| {
            *counts.entry(store.city.as_str()).or_insert(0) += 1;
            counts
        });
    let mut groups = stores
        .iter()
        .map(|store| {
            if city_counts.get(store.city.as_str()) == Some(&1) {
                store.county.as_deref().unwrap_or(&store.city)
            } else {
                store.city.as_str()
            }
        })
        .collect::<Vec<_>>();
    groups.sort();
    groups.dedup();
    for group in groups {
        html.push_str(&format!(
            "<option value=\"{}\">{}</option>",
            html_escape(&title_case(group)),
            html_escape(&title_case(group))
        ));
    }
    html.push_str(
        "</select>\n        <table><thead><tr><th>Product</th><th>Vintage</th><th>Type</th><th>Volume (ml)</th><th>Price (SEK)</th>",
    );

    for store in &stores {
        let label = store
            .alias
            .as_deref()
            .filter(|alias| !alias.is_empty())
            .unwrap_or(&store.display_name);
        html.push_str(&format!(
            "<th data-store-city=\"{}\">{}<br><small>{}</small></th>",
            html_escape(&title_case(
                if city_counts.get(store.city.as_str()) == Some(&1) {
                    store.county.as_deref().unwrap_or(&store.city)
                } else {
                    store.city.as_str()
                }
            )),
            html_escape(label),
            html_escape(&store.site_id)
        ));
    }
    html.push_str("<th>Total bottles</th>");
    html.push_str("</tr></thead><tbody>");

    for (product_id, (name, price, volume, vintage, category_level3, image_url)) in products {
        html.push_str("<tr>");
        let tooltip = image_url
            .as_deref()
            .map(|url| {
                format!(
                    " data-tooltip-image=\"{}\"",
                    html_escape(&format!("{url}.png"))
                )
            })
            .unwrap_or_default();
        html.push_str(&format!("<td{}>{}</td>", tooltip, html_escape(name)));
        html.push_str(&format!(
            "<td>{}</td>",
            vintage.as_deref().map(html_escape).unwrap_or_default()
        ));
        html.push_str(&format!(
            "<td>{}</td>",
            category_level3
                .as_deref()
                .map(html_escape)
                .unwrap_or_default()
        ));
        html.push_str(&format!("<td>{volume:.0}</td>"));
        let price_text = if price.fract() == 0.0 {
            format!("{price:.0}")
        } else {
            format!("{price:.2}")
        };
        html.push_str(&format!("<td>{price_text}</td>"));
        for store in &stores {
            let stock = matrix
                .get(&(store.site_id.clone(), product_id.clone()))
                .copied()
                .unwrap_or(0);
            let class = if stock > 0 {
                "available"
            } else {
                "unavailable"
            };
            html.push_str(&format!(
                "<td data-store-city=\"{}\" class=\"{class}\">{stock}</td>",
                html_escape(&title_case(
                    if city_counts.get(store.city.as_str()) == Some(&1) {
                        store.county.as_deref().unwrap_or(&store.city)
                    } else {
                        store.city.as_str()
                    }
                ))
            ));
        }
        let total = stores
            .iter()
            .map(|store| {
                matrix
                    .get(&(store.site_id.clone(), product_id.clone()))
                    .copied()
                    .unwrap_or(0)
            })
            .sum::<i64>();
        html.push_str(&format!("<td>{total}</td>"));
        html.push_str("</tr>");
    }

    let grand_total = matrix.values().sum::<i64>();
    html.push_str(
        "<tr><td><strong>Total bottles per store</strong></td><td></td><td></td><td></td><td></td>",
    );
    for store in &stores {
        let total = products
            .iter()
            .map(|(product_id, _)| {
                matrix
                    .get(&(store.site_id.clone(), product_id.clone()))
                    .copied()
                    .unwrap_or(0)
            })
            .sum::<i64>();
        html.push_str(&format!(
            "<td data-store-city=\"{}\"><strong>{total}</strong></td>",
            html_escape(&title_case(
                if city_counts.get(store.city.as_str()) == Some(&1) {
                    store.county.as_deref().unwrap_or(&store.city)
                } else {
                    store.city.as_str()
                }
            ))
        ));
    }
    html.push_str(&format!("<td><strong>{grand_total}</strong></td>"));
    html.push_str("</tr>");
    html.push_str("</tbody></table>");

    let mut dates = stores
        .iter()
        .flat_map(|store| store.opening_hours.iter().map(|hours| hours.date.clone()))
        .collect::<Vec<_>>();
    dates.sort();
    dates.dedup();
    html.push_str("<h2>Opening hours</h2><table><thead><tr><th>Date</th>");
    for store in &stores {
        let label = store
            .alias
            .as_deref()
            .filter(|alias| !alias.is_empty())
            .unwrap_or(&store.display_name);
        html.push_str(&format!(
            "<th data-store-city=\"{}\">{}</th>",
            html_escape(&title_case(
                if city_counts.get(store.city.as_str()) == Some(&1) {
                    store.county.as_deref().unwrap_or(&store.city)
                } else {
                    store.city.as_str()
                }
            )),
            html_escape(label)
        ));
    }
    html.push_str("</tr></thead><tbody>");
    for date in dates {
        html.push_str("<tr>");
        let date_label = date.split('T').next().unwrap_or(&date);
        html.push_str(&format!("<td>{}</td>", html_escape(date_label)));
        for store in &stores {
            let hours = store.opening_hours.iter().find(|hours| hours.date == date);
            let value = match hours {
                Some(hours) if hours.open_from.is_some() && hours.open_to.is_some() => format!(
                    "{}-{}",
                    hours
                        .open_from
                        .as_deref()
                        .and_then(|time| time.split(':').next())
                        .unwrap_or_default(),
                    hours
                        .open_to
                        .as_deref()
                        .and_then(|time| time.split(':').next())
                        .unwrap_or_default()
                ),
                Some(hours) => hours.reason.clone().unwrap_or_default(),
                None => String::new(),
            };
            html.push_str(&format!(
                "<td data-store-city=\"{}\">{}</td>",
                html_escape(&title_case(
                    if city_counts.get(store.city.as_str()) == Some(&1) {
                        store.county.as_deref().unwrap_or(&store.city)
                    } else {
                        store.city.as_str()
                    }
                )),
                html_escape(&value)
            ));
        }
        html.push_str("</tr>");
    }
    html.push_str("</tbody></table>");
    html.push_str(
        "\n<script>\n\
         (() => {\n\
           const table = document.querySelector('table');\n\
           const headers = [...table.querySelectorAll('thead th')];\n\
           const body = table.tBodies[0];\n\
           const cityFilter = document.getElementById('city-filter');\n\
           cityFilter.value = 'all';\n\
           cityFilter.selectedIndex = 0;\n\
           window.addEventListener('pageshow', () => {\n\
             cityFilter.value = 'all';\n\
             cityFilter.selectedIndex = 0;\n\
           });\n\
           /*\n\
           cityFilter.addEventListener('change', () => {\n\
             const city = cityFilter.value;\n\
             document.querySelectorAll('[data-store-city]').forEach(cell => {\n\
               cell.style.display = city === 'all' || cell.dataset.storeCity === city ? '' : 'none';\n\
             });\n\
             const visibleStoreCells = [...table.querySelectorAll('thead th[data-store-city]')]\n+               .filter(cell => cell.style.display !== 'none');\n+             const visibleColumnIndexes = visibleStoreCells.map(cell => [...cell.parentNode.cells].indexOf(cell));\n+             const productRows = [...body.querySelectorAll('tr')].filter(row => !row.querySelector('strong'));\n+             productRows.forEach(row => {\n+               const total = visibleColumnIndexes.reduce((sum, column) => {\n+                 const value = Number(row.cells[column]?.textContent.trim() || 0);\n+                 return sum + value;\n+               }, 0);\n+               row.lastElementChild.textContent = total;\n+             });\n+             const totalRow = [...body.querySelectorAll('tr')].find(row => row.querySelector('strong'));\n+             if (totalRow) {\n+               totalRow.lastElementChild.textContent = visibleColumnIndexes.reduce((sum, column) => {\n+                 const value = Number(totalRow.cells[column]?.textContent.trim() || 0);\n+                 return sum + value;\n+               }, 0);\n+             }\n            });\n*** End Patch
           });\n\
           */\n\
           const tooltip = document.createElement('div');\n\
           tooltip.id = 'bottle-tooltip';\n\
           document.body.appendChild(tooltip);\n\
           for (const cell of table.querySelectorAll('td[data-tooltip-image]')) {\n\
             cell.addEventListener('mouseenter', () => {\n\
               tooltip.innerHTML = '';\n\
               const image = document.createElement('img');\n\
               image.src = cell.dataset.tooltipImage;\n\
               image.alt = 'Bottle image';\n\
               tooltip.appendChild(image);\n\
               tooltip.style.display = 'block';\n\
             });\n\
             cell.addEventListener('mousemove', event => {\n\
               tooltip.style.left = `${Math.min(event.clientX + 12, window.innerWidth - 220)}px`; \n\
               tooltip.style.top = `${Math.min(event.clientY + 12, window.innerHeight - 320)}px`; \n\
             });\n\
             cell.addEventListener('mouseleave', () => tooltip.style.display = 'none');\n\
           }\n\
           headers.forEach((header, column) => {\n\
             header.addEventListener('click', () => {\n\
               const previous = header.dataset.direction;\n\
               const direction = previous === 'asc' ? 'desc' : 'asc';\n\
               headers.forEach(item => delete item.dataset.direction);\n\
               header.dataset.direction = direction;\n\
               const rows = [...body.querySelectorAll('tr')].filter(row => !row.querySelector('strong'));\n\
               const totalRow = [...body.querySelectorAll('tr')].find(row => row.querySelector('strong'));\n\
               const normalize = value => value.trim().replace(/\\s+/g, ' ');\n\
               const numeric = value => Number(normalize(value).replace(/[^0-9.-]/g, '') || 0);\n\
               rows.sort((left, right) => {\n\
                 const a = normalize(left.cells[column]?.textContent ?? '');\n\
                 const b = normalize(right.cells[column]?.textContent ?? '');\n\
                 const aNumber = numeric(a);\n\
                 const bNumber = numeric(b);\n\
                 const numericColumn = column === 3 || column === 4 || column >= 5;\n\
                 let comparison;\n\
                 if (numericColumn) {\n\
                   comparison = aNumber - bNumber;\n\
                 } else {\n\
                   comparison = a.localeCompare(b, 'sv');\n\
                 }\n\
                 return direction === 'asc' ? comparison : -comparison;\n\
               });\n\
               rows.forEach(row => body.appendChild(row));\n\
               if (totalRow) body.appendChild(totalRow);\n\
             });\n\
           });\n\
         })();\n\
         </script>\n\
         <script>\n\
         (() => {\n\
           const table = document.querySelector('table');\n\
           const body = table.tBodies[0];\n\
           const cityFilter = document.getElementById('city-filter');\n\
           cityFilter.addEventListener('change', () => {\n\
             const city = cityFilter.value;\n\
             const allTables = [...document.querySelectorAll('table')];\n\
             const bottleTable = allTables[0];\n\
             const openingTable = allTables[1];\n\
             const storeHeaders = [...bottleTable.querySelectorAll('thead th[data-store-city]')];\n\
             [...openingTable.querySelectorAll('thead th[data-store-city]')].forEach(header => {\n\
               header.style.display = city === 'all' || header.dataset.storeCity === city ? '' : 'none';\n\
             });\n\
             document.querySelectorAll('table tbody td[data-store-city]').forEach(cell => {\n\
               cell.style.display = city === 'all' || cell.dataset.storeCity === city ? '' : 'none';\n\
             });\n\
             const visibleHeaders = storeHeaders.filter(header => {
               const visible = city === 'all' || header.dataset.storeCity === city;
               header.style.display = visible ? '' : 'none';
               return visible;
             });
             const visibleIndexes = visibleHeaders.map(header => [...header.parentNode.cells].indexOf(header));
             const storeRows = [...body.querySelectorAll('tr')].filter(row => !row.querySelector('strong'));
             storeRows.forEach(row => {
               row.lastElementChild.textContent = visibleIndexes.reduce((sum, index) => {
                 return sum + Number(row.cells[index]?.textContent.trim() || 0);
               }, 0);
             });
             const totalRow = [...body.querySelectorAll('tr')].find(row => row.querySelector('strong'));
             if (totalRow) {
               totalRow.lastElementChild.textContent = visibleIndexes.reduce((sum, index) => {
                 return sum + Number(totalRow.cells[index]?.textContent.trim() || 0);
               }, 0);
             }\n
           });
         })();
         </script></body></html>\n",
    );
    html
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = AppConfig::from_args()?;
    if config.clear_cache {
        if config.cache_dir.exists() {
            fs::remove_dir_all(&config.cache_dir).with_context(|| {
                format!(
                    "failed to clear cache directory {}",
                    config.cache_dir.display()
                )
            })?;
        }
        println!("Cleared cache at {}", config.cache_dir.display());
    }
    let static_cookies = parse_cookies(Path::new(&config.cookies_file))?;
    let client = Client::builder()
        .user_agent("Mozilla/5.0 (compatible; Firefox/1.0)")
        .build()?;
    let mut static_cookies = static_cookies;
    let genesys_user_id = resolve_genesys_user_id(&client, &config.cache_dir, &config.url).await?;
    static_cookies.insert("systembolaget.genesys_user_id".into(), genesys_user_id);
    let mut stores = fetch_stores(&client, &config.api_key, &config.cache_dir).await?;
    stores.retain(|store| !store.opening_hours.is_empty());
    if stores.is_empty() {
        bail!("store endpoint returned no stores");
    }

    println!("Fetching search results for {} stores...", stores.len());
    let search_results = stream::iter(stores.iter().cloned())
        .map(|store| {
            let client = client.clone();
            let config = &config;
            let static_cookies = &static_cookies;
            async move {
                let products = fetch_store_products(
                    &client,
                    &config.api_key,
                    &config.cache_dir,
                    &config.url,
                    &store.site_id,
                    static_cookies,
                )
                .await?;
                Ok::<_, anyhow::Error>((store, products))
            }
        })
        .buffer_unordered(6)
        .collect::<Vec<_>>()
        .await;

    let mut search_results = search_results.into_iter().collect::<Result<Vec<_>>>()?;
    search_results.sort_by(|(a, _), (b, _)| a.site_id.cmp(&b.site_id));

    let mut products_by_id = BTreeMap::new();
    let mut requests = Vec::new();
    for (store, products) in &search_results {
        for product in products {
            let summary = (
                product_name(product),
                product.price,
                product.volume,
                product.vintage.clone(),
                product.category_level3.clone(),
                product
                    .images
                    .as_ref()
                    .and_then(|images| images.first())
                    .map(|image| image.image_url.clone()),
            );
            if let Some(existing) = products_by_id.insert(product.product_id.clone(), summary) {
                if existing.1 != product.price {
                    bail!(
                        "price mismatch for product {} ({}): {:.2} SEK in store {}, {:.2} SEK in another store",
                        product.product_id,
                        product_name(product),
                        product.price,
                        store.site_id,
                        existing.1
                    );
                }
            }
            requests.push((store.site_id.clone(), product.product_id.clone()));
        }
    }
    requests.sort();
    requests.dedup();

    println!(
        "Fetching stock for {} store/product combinations...",
        requests.len()
    );
    let stock_results = stream::iter(requests)
        .map(|(store_id, product_id)| {
            let client = client.clone();
            let config = &config;
            let static_cookies = &static_cookies;
            async move {
                let stock = fetch_stock(
                    &client,
                    &config.api_key,
                    &config.cache_dir,
                    &config.url,
                    &store_id,
                    &product_id,
                    static_cookies,
                )
                .await?;
                Ok::<_, anyhow::Error>((store_id, product_id, stock))
            }
        })
        .buffer_unordered(12)
        .collect::<Vec<_>>()
        .await;

    let mut matrix = HashMap::new();
    for result in stock_results {
        let (store_id, product_id, stock) = result?;
        matrix.insert((store_id, product_id), stock);
    }

    let mut products = products_by_id.into_iter().collect::<Vec<(
        String,
        (
            String,
            f64,
            f64,
            Option<String>,
            Option<String>,
            Option<String>,
        ),
    )>>();
    products.sort_by(
        |(_, (name_a, _, volume_a, vintage_a, _, _)),
         (_, (name_b, _, volume_b, vintage_b, _, _))| {
            swedish_sort_key(name_a)
                .cmp(&swedish_sort_key(name_b))
                .then_with(|| vintage_a.cmp(vintage_b))
                .then_with(|| volume_a.total_cmp(volume_b))
        },
    );
    let product_count = products.len();
    let html = render_html(&stores, &products, &matrix);
    fs::write(&config.output_file, html)
        .with_context(|| format!("failed to write {}", config.output_file))?;
    println!(
        "Wrote {} products across {} stores to {}",
        product_count,
        stores.len(),
        config.output_file
    );
    Ok(())
}
