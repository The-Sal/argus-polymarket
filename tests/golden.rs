//! Golden-example test: if ARGUS_GOLDEN_DIR is set, every `*.json` file in it is deserialized
//! into the type selected by its filename (see tests/README.md). Without the env var the test
//! is a no-op so `cargo test` stays offline and green.

use argus_polymarket::*;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::path::Path;

fn check<T: DeserializeOwned>(path: &Path, v: &Value) -> Result<(), String> {
    // A top-level array is treated as a list of that type (e.g. get_positions, get_orders).
    let items: Vec<&Value> = match v {
        Value::Array(a) => a.iter().collect(),
        other => vec![other],
    };
    for (i, item) in items.iter().enumerate() {
        serde_json::from_value::<T>((*item).clone())
            .map_err(|e| format!("{} [item {i}]: {e}", path.display()))?;
    }
    Ok(())
}

/// A full P1 push envelope whose `data` must also deserialize as `T` (e.g. account_update).
fn check_envelope<T: DeserializeOwned>(path: &Path, v: &Value) -> Result<(), String> {
    check::<InBoundMessage>(path, v)?;
    check::<T>(path, v.get("data").unwrap_or(&Value::Null))
}

/// `cancel_order` is parsed by hand in socket.rs (OrderCancelled has no Deserialize): it expects an
/// object with a `not_canceled` key (any value) and a `canceled` key that is a `Vec<String>`.
fn check_cancel_order(path: &Path, v: &Value) -> Result<(), String> {
    let obj = v.as_object().ok_or_else(|| format!("{}: not an object", path.display()))?;
    obj.get("not_canceled").ok_or_else(|| format!("{}: missing not_canceled", path.display()))?;
    let canceled = obj.get("canceled").ok_or_else(|| format!("{}: missing canceled", path.display()))?;
    serde_json::from_value::<Vec<String>>(canceled.clone())
        .map(|_| ())
        .map_err(|e| format!("{}: canceled: {e}", path.display()))
}

/// Maps a normalized filename prefix to a deserialization check.
fn dispatch(kind: &str, path: &Path, v: &Value) -> Option<Result<(), String>> {
    Some(match kind {
        "position" | "positions" | "polymarket_position" => check::<PolymarketPosition>(path, v),
        "order" | "orders" | "order_status" | "polymarket_order" => check::<PolyMarketOrder>(path, v),
        "order_event" | "orderevent" => check::<OrderEvent>(path, v),
        "trade_event" | "tradeevent" => check::<TradeEvent>(path, v),
        "maker_order" | "makerorder" => check::<MakerOrder>(path, v),
        "order_placed" | "orderplacedmsg" | "place_order" => check::<OrderPlacedMsg>(path, v),
        "place_multiple_orders" => check::<PlaceMultipleOrdersResponse>(path, v),
        "cancel_multiple_orders" => check::<CancelledMultipleOrdersResponse>(path, v),
        "clob_info" | "clobinfo" | "clob_id_information" => check::<CLOBInfo>(path, v),
        "subscription" | "subscribe" => check::<SubscriptionResponse>(path, v),
        "unsubscription" | "unsubscribe" => check::<UnsubscriptionResponse>(path, v),
        "rtds_unsubscription" | "rtds_unsubscribe" => check::<RTDSUnsubscriptionResponse>(path, v),
        "inbound_message" | "inbound" | "envelope" | "envelope_ok" | "envelope_error"
        | "envelope_compressed" => check::<InBoundMessage>(path, v),
        "account_update_order" => check_envelope::<OrderEvent>(path, v),
        "account_update_trade" => check_envelope::<TradeEvent>(path, v),
        "cancel_order" => check_cancel_order(path, v),
        // get_balance / get_token_balance / get_price_to_beat are bare JSON numbers read as f64
        "balance" | "token_balance" | "price_to_beat" => check::<f64>(path, v),
        // arrays are split per item by check(), so each element must be a String
        "search_markets" => check::<String>(path, v),
        _ => return None,
    })
}

fn kind_of(path: &Path) -> String {
    let stem = path.file_stem().unwrap().to_string_lossy().to_lowercase().replace('-', "_");
    // `<kind>__<variant>` or `<kind>.<variant>` -> kind
    let stem = stem.split("__").next().unwrap().to_string();
    stem.split('.').next().unwrap().to_string()
}

#[test]
fn golden_examples_deserialize() {
    let Ok(dir) = std::env::var("ARGUS_GOLDEN_DIR") else {
        eprintln!("ARGUS_GOLDEN_DIR not set; skipping golden examples");
        return;
    };
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("cannot read ARGUS_GOLDEN_DIR={dir}: {e}"))
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    assert!(!files.is_empty(), "no *.json files in {dir}");

    let mut failures = Vec::new();
    for path in &files {
        let text = std::fs::read_to_string(path).unwrap();
        let v: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(e) => {
                failures.push(format!("{}: invalid JSON: {e}", path.display()));
                continue;
            }
        };
        match dispatch(&kind_of(path), path, &v) {
            Some(Ok(())) => println!("ok   {}", path.display()),
            Some(Err(e)) => failures.push(e),
            None => failures.push(format!(
                "{}: unrecognised filename prefix '{}' (see tests/README.md)",
                path.display(),
                kind_of(path)
            )),
        }
    }
    assert!(failures.is_empty(), "golden failures:\n{}", failures.join("\n"));
}
