//! Offline JSON contract tests: each response type is deserialized from hand-written fixtures
//! shaped exactly like Argus's Python output (see tests/README.md).

use argus_polymarket::*;
use serde::de::DeserializeOwned;
use serde_json::Value;

const V2_ID: &str =
    "495099235152725588201991226912420825532590817323357329480139627250245959680";

fn raw(name: &str) -> String {
    let p = format!("{}/tests/fixtures/{}.json", env!("CARGO_MANIFEST_DIR"), name);
    std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("cannot read {p}: {e}"))
}

fn load<T: DeserializeOwned>(name: &str) -> T {
    serde_json::from_str(&raw(name)).unwrap_or_else(|e| panic!("{name} failed to parse: {e}"))
}

fn value(name: &str) -> Value {
    serde_json::from_str(&raw(name)).unwrap()
}

fn parses<T: DeserializeOwned>(v: &Value) -> bool {
    serde_json::from_value::<T>(v.clone()).is_ok()
}

/// Returns a copy of the fixture with `key` replaced by `new`.
fn with<T: DeserializeOwned>(name: &str, key: &str, new: Value) -> bool {
    let mut v = value(name);
    v[key] = new;
    parses::<T>(&v)
}

/// Returns true if removing `key` still parses.
fn without<T: DeserializeOwned>(name: &str, key: &str) -> bool {
    let mut v = value(name);
    v.as_object_mut().unwrap().remove(key);
    parses::<T>(&v)
}

#[test]
fn v2_id_is_75_digits() {
    assert_eq!(V2_ID.len(), 75);
}

// ---------------------------------------------------------------- PolymarketPosition

#[test]
fn position_v1() {
    let p: PolymarketPosition = load("position__v1");
    assert_eq!(p.size, 12.5);
    assert_eq!(p.outcome_index, 0);
    assert!(!p.negative_risk);
    assert!(p.asset.starts_with("7193258401") && p.asset.chars().all(|c| c.is_ascii_digit()));
    assert_eq!(p.event_id, "12345");
}

#[test]
fn position_v2_big_id_and_unknown_keys() {
    let p: PolymarketPosition = load("position__v2");
    assert_eq!(p.asset, V2_ID);
    assert_eq!(p.opposite_asset, V2_ID);
    assert_eq!(p.outcome_index, 1);
    assert!(p.negative_risk && p.redeemable);
    assert_eq!(p.cash_pnl, -0.3);
}

#[test]
fn position_negative_cases() {
    // numeric id must fail: Argus must always quote ids
    let numeric = Value::from(1234u64);
    assert!(!with::<PolymarketPosition>("position__v1", "asset", numeric.clone()));
    assert!(!with::<PolymarketPosition>("position__v1", "opposite_asset", numeric));
    // null required fields
    for k in ["asset", "size", "title", "outcome_index", "negative_risk", "end_date", "event_id"] {
        assert!(!with::<PolymarketPosition>("position__v1", k, Value::Null), "{k}=null");
        assert!(!without::<PolymarketPosition>("position__v1", k), "{k} missing");
    }
    // floats are strict JSON numbers (no string-number coercion) in positions
    assert!(!with::<PolymarketPosition>("position__v1", "size", Value::from("12.5")));
    // camelCase keys (Position.to_dict) are NOT accepted; Argus must send dataclasses.asdict
    let mut v = value("position__v1");
    let o = v.as_object_mut().unwrap();
    let c = o.remove("condition_id").unwrap();
    o.insert("conditionId".into(), c);
    assert!(!parses::<PolymarketPosition>(&v));
}

// ---------------------------------------------------------------- PolyMarketOrder

#[test]
fn order_v1() {
    let o: PolyMarketOrder = load("order__v1");
    assert_eq!(o.status, "LIVE");
    assert_eq!(o.price, "0.45");
    assert_eq!(o.created_at, 1746000000);
    assert!(o.associate_trades.is_empty());
}

#[test]
fn order_v2() {
    let o: PolyMarketOrder = load("order__v2");
    assert_eq!(o.asset_id, V2_ID);
    assert_eq!(o.associate_trades.len(), 1);
    assert_eq!(o.order_type, "GTD");
}

#[test]
fn order_negative_cases() {
    assert!(!with::<PolyMarketOrder>("order__v1", "id", Value::from(5)));
    assert!(!with::<PolyMarketOrder>("order__v1", "asset_id", Value::from(5)));
    // sizes/prices are strings in this type: numbers must fail
    assert!(!with::<PolyMarketOrder>("order__v1", "price", Value::from(0.45)));
    assert!(!with::<PolyMarketOrder>("order__v1", "original_size", Value::from(10)));
    for k in ["id", "status", "asset_id", "price", "created_at", "expiration"] {
        assert!(!with::<PolyMarketOrder>("order__v1", k, Value::Null), "{k}=null");
    }
    // created_at must be an integer, not a string
    assert!(!with::<PolyMarketOrder>("order__v1", "created_at", Value::from("1746000000")));
    // associate_trades may be absent
    assert!(without::<PolyMarketOrder>("order__v1", "associate_trades"));
}

// ---------------------------------------------------------------- OrderEvent

#[test]
fn order_event_v1() {
    let e: OrderEvent = load("order_event__v1");
    assert_eq!(e.order_id, "0xorder1");
    assert_eq!(e.status, OrderStatus::Live);
    assert_eq!(e.side, OrderSide::Buy);
    assert_eq!(e.order_type, OrderType::GTC);
    assert_eq!(e.price, 0.45);
    assert_eq!(e.original_size, 10.0);
    assert_eq!(e.matched_size, Some(0.0));
    assert_eq!(e.created_at, 1746000000);
    assert_eq!(e.timestamp, 1746000000123);
    assert_eq!(e.subtype, "PLACEMENT");
}

#[test]
fn order_event_v2() {
    let e: OrderEvent = load("order_event__v2");
    assert_eq!(e.asset_id, V2_ID);
    assert_eq!(e.status, OrderStatus::Cancelled); // "CANCELED" alias
    assert_eq!(e.side, OrderSide::Sell);
    assert_eq!(e.order_type, OrderType::GTD);
    assert_eq!(e.matched_size, Some(2.5));
    assert_eq!(e.associate_trades.len(), 1);
}

#[test]
fn order_event_tagged_enum() {
    let mut v = value("order_event__v2");
    v["event_type"] = "order".into();
    let ev: PolymarketEvent = serde_json::from_value(v).unwrap();
    assert!(matches!(ev, PolymarketEvent::Order(_)));
}

#[test]
fn order_event_negative_cases() {
    assert!(!with::<OrderEvent>("order_event__v1", "id", Value::from(1)));
    assert!(!with::<OrderEvent>("order_event__v1", "asset_id", Value::from(1)));
    for k in ["id", "status", "side", "order_type", "price", "created_at", "timestamp", "owner", "type"] {
        assert!(!with::<OrderEvent>("order_event__v1", k, Value::Null), "{k}=null");
    }
    // enum values must be exact upper-case strings
    assert!(!with::<OrderEvent>("order_event__v1", "side", "buy".into()));
    assert!(!with::<OrderEvent>("order_event__v1", "status", "FILLED".into()));
    assert!(!with::<OrderEvent>("order_event__v1", "status", "".into()));
    assert!(!with::<OrderEvent>("order_event__v1", "order_type", "".into()));
    // empty-string numerics are rejected for required u64/f64 fields
    assert!(!with::<OrderEvent>("order_event__v1", "created_at", "".into()));
    // Optional numerics tolerate null / empty / missing
    assert!(with::<OrderEvent>("order_event__v1", "size_matched", Value::Null));
    assert!(with::<OrderEvent>("order_event__v1", "size_matched", "".into()));
    assert!(without::<OrderEvent>("order_event__v1", "size_matched"));
    // the Python OrderEvent has no last_update: the SDK must default it
    assert!(without::<OrderEvent>("order_event__v1", "last_update"));
}

// ---------------------------------------------------------------- MakerOrder

#[test]
fn maker_order_v1_v2() {
    let m: MakerOrder = load("maker_order__v1");
    assert_eq!(m.matched_amount, 5.0);
    assert_eq!(m.fee_rate_bps, "0");
    assert_eq!(m.outcome_index, 0);
    assert_eq!(m.side, OrderSide::Sell);
    let m: MakerOrder = load("maker_order__v2");
    assert_eq!(m.asset_id, V2_ID);
    assert_eq!(m.outcome_index, 1);
}

#[test]
fn maker_order_negative_cases() {
    assert!(!with::<MakerOrder>("maker_order__v1", "asset_id", Value::from(1)));
    assert!(!with::<MakerOrder>("maker_order__v1", "order_id", Value::from(1)));
    // Python MakerOrder.fee_rate_bps is `int`; the SDK needs a string
    assert!(!with::<MakerOrder>("maker_order__v1", "fee_rate_bps", Value::from(0)));
    for k in ["matched_amount", "price", "outcome_index", "side", "owner"] {
        assert!(!with::<MakerOrder>("maker_order__v1", k, Value::Null), "{k}=null");
        assert!(!without::<MakerOrder>("maker_order__v1", k), "{k} missing");
    }
}

// ---------------------------------------------------------------- TradeEvent

#[test]
fn trade_event_v1() {
    let t: TradeEvent = load("trade_event__v1");
    assert_eq!(t.trade_id, "trade-1");
    assert_eq!(t.order_id, "0xorder1");
    assert_eq!(t.size, 5.0);
    assert_eq!(t.status, OrderStatus::Matched);
    assert_eq!(t.trader_side, TraderSide::Taker);
    assert_eq!(t.match_time, 1746000005);
    assert_eq!(t.maker_orders.len(), 1);
    assert_eq!(t.role, None);
    assert_eq!(t.fee, None);
    assert_eq!(t.counterparty_profile_id, None);
}

#[test]
fn trade_event_v2() {
    let t: TradeEvent = load("trade_event__v2");
    assert_eq!(t.asset_id, V2_ID);
    assert_eq!(t.maker_orders[0].asset_id, V2_ID);
    assert_eq!(t.status, OrderStatus::Confirmed);
    assert_eq!(t.trader_side, TraderSide::Maker);
    // `role` and `fee` are real (optional) TradeEvent fields, so they are consumed, not ignored
    assert_eq!(t.role, Some(TraderSide::Maker));
    assert_eq!(t.fee, Some(0.0125));
}

#[test]
fn trade_event_negative_cases() {
    assert!(!with::<TradeEvent>("trade_event__v1", "id", Value::from(1)));
    assert!(!with::<TradeEvent>("trade_event__v1", "asset_id", Value::from(1)));
    assert!(!with::<TradeEvent>("trade_event__v1", "taker_order_id", Value::from(1)));
    for k in [
        "id", "asset_id", "side", "price", "size", "timestamp", "taker_order_id", "market",
        "transaction_hash", "trade_owner", "maker_orders", "status", "trader_side", "match_time",
        "last_update", "bucket_index", "fee_rate_bps", "owner", "maker_address",
    ] {
        assert!(!with::<TradeEvent>("trade_event__v1", k, Value::Null), "{k}=null");
    }
    // Python TradeEvent.trader_side defaults to ""; the SDK rejects that value
    assert!(!with::<TradeEvent>("trade_event__v1", "trader_side", "".into()));
    // a maker order with a numeric asset id poisons the whole trade
    let mut v = value("trade_event__v1");
    v["maker_orders"][0]["asset_id"] = Value::from(1);
    assert!(!parses::<TradeEvent>(&v));
    // role / fee / counterparty_profile_id are optional
    assert!(without::<TradeEvent>("trade_event__v1", "role"));
    assert!(with::<TradeEvent>("trade_event__v1", "role", Value::Null));
    assert!(with::<TradeEvent>("trade_event__v1", "fee", "".into()));
}

#[test]
fn trade_event_tagged_enum() {
    let ev: PolymarketEvent = serde_json::from_value(value("trade_event__v2")).unwrap();
    assert!(matches!(ev, PolymarketEvent::Trade(_)));
}

// ---------------------------------------------------------------- OrderPlacedMsg & friends

#[test]
fn order_placed() {
    let m: OrderPlacedMsg = load("order_placed__v1");
    assert!(m.success);
    assert_eq!(m.status, "live");
    assert_eq!(m.order_id, "0xorder1");
    let m: OrderPlacedMsg = load("order_placed__v2");
    assert_eq!(m.order_id, format!("0x{V2_ID}"));
}

#[test]
fn order_placed_negative_cases() {
    assert!(!with::<OrderPlacedMsg>("order_placed__v1", "orderID", Value::from(5)));
    assert!(!with::<OrderPlacedMsg>("order_placed__v1", "orderID", Value::Null));
    assert!(!with::<OrderPlacedMsg>("order_placed__v1", "success", "true".into()));
    assert!(!with::<OrderPlacedMsg>("order_placed__v1", "takingAmount", Value::from(0)));
    // snake_case spellings are not accepted
    assert!(!without::<OrderPlacedMsg>("order_placed__v1", "errorMsg"));
}

#[test]
fn place_multiple_orders() {
    let r: PlaceMultipleOrdersResponse = load("place_multiple_orders__v1");
    assert_eq!(r.success.len(), 1);
    assert_eq!(r.failed.len(), 1);
    let r: PlaceMultipleOrdersResponse = load("place_multiple_orders__v2");
    assert_eq!(r.success[0].order_id, format!("0x{V2_ID}"));
    assert!(r.failed.is_empty());
    assert!(!with::<PlaceMultipleOrdersResponse>("place_multiple_orders__v1", "success", Value::Null));
}

#[test]
fn cancel_multiple_orders() {
    let r: CancelledMultipleOrdersResponse = load("cancel_multiple_orders__v1");
    assert_eq!(r.canceled.len(), 1);
    assert_eq!(r.not_canceled.len(), 1);
    let r: CancelledMultipleOrdersResponse = load("cancel_multiple_orders__v2");
    assert_eq!(r.not_canceled.keys().next().unwrap(), &format!("0x{V2_ID}"));
    // not_canceled values must be strings
    assert!(!with::<CancelledMultipleOrdersResponse>(
        "cancel_multiple_orders__v1",
        "not_canceled",
        serde_json::json!({"0x1": 5})
    ));
}

// ---------------------------------------------------------------- CLOBInfo & subscriptions

#[test]
fn clob_info() {
    let c: CLOBInfo = load("clob_info__v1");
    assert_eq!(c.outcome, "Up");
    assert!(c.aot_p2_symbol.ends_with(
        "71932584010443157622558830267843190611298447205503976812544163380931702259144"
    ));
    let c: CLOBInfo = load("clob_info__v2");
    assert_eq!(c.aot_p2_symbol, format!("ticker-slug-{V2_ID}"));
    assert_eq!(c.ticker, "ticker");
    for k in ["event_name", "market_name", "outcome", "ticker", "market_slug", "aot_p2_symbol"] {
        assert!(!with::<CLOBInfo>("clob_info__v1", k, Value::Null), "{k}=null");
        assert!(!with::<CLOBInfo>("clob_info__v1", k, Value::from(1)), "{k}=1");
        assert!(!without::<CLOBInfo>("clob_info__v1", k), "{k} missing");
    }
}

#[test]
fn subscription_responses() {
    let s: SubscriptionResponse = load("subscription__v1");
    assert_eq!(s.subscribed.len(), 1);
    assert!(s.failed.is_empty());
    let s: SubscriptionResponse = load("subscription__v2");
    assert_eq!(s.subscribed[0], V2_ID);
    let u: UnsubscriptionResponse = load("unsubscription__v2");
    assert_eq!(u.subscribed[0], V2_ID);
    let _: UnsubscriptionResponse = load("unsubscription__v1");
    let r: RTDSUnsubscriptionResponse = load("rtds_unsubscription__v2");
    assert_eq!(r.unsubscribed, vec!["RTDS_MAGIC_ID"]);
    let _: RTDSUnsubscriptionResponse = load("rtds_unsubscription__v1");
}

#[test]
fn subscription_negative_cases() {
    // numeric token ids inside the arrays must fail
    assert!(!with::<SubscriptionResponse>("subscription__v1", "subscribed", serde_json::json!([1234])));
    assert!(!with::<SubscriptionResponse>("subscription__v1", "failed", Value::Null));
    assert!(!with::<UnsubscriptionResponse>("unsubscription__v1", "unsubscribed", serde_json::json!([1234])));
    assert!(!with::<RTDSUnsubscriptionResponse>("rtds_unsubscription__v1", "unsubscribed", Value::Null));
    // the legacy `subscribed`-keyed shape is still accepted for UnsubscriptionResponse but not for RTDS
    let legacy = serde_json::json!({"subscribed": ["1"], "failed": []});
    assert!(parses::<UnsubscriptionResponse>(&legacy));
    assert!(!parses::<RTDSUnsubscriptionResponse>(&legacy));
}

// ---------------------------------------------------------------- InBoundMessage envelope

#[test]
fn inbound_message() {
    let m: InBoundMessage = load("inbound_message__v1");
    assert_eq!(m.action, "subscribe");
    assert_eq!(m.error, None);
    assert_eq!(m.compressed, Some(false));
    assert!(m.correlation_id.is_some());
    let m: InBoundMessage = load("inbound_message__v2");
    let s: SubscriptionResponse = serde_json::from_value(m.data).unwrap();
    assert_eq!(s.subscribed[0], V2_ID);
}

#[test]
fn inbound_message_optionals_and_negatives() {
    // push messages carry no correlation_id; Option fields may be missing
    let m: InBoundMessage =
        serde_json::from_str(r#"{"action":"notification","data":{"x":1},"error":null}"#).unwrap();
    assert!(m.correlation_id.is_none() && m.compressed.is_none());
    // `data` and `action` are mandatory, and action must be a string
    assert!(!without::<InBoundMessage>("inbound_message__v1", "data"));
    assert!(!without::<InBoundMessage>("inbound_message__v1", "action"));
    assert!(!with::<InBoundMessage>("inbound_message__v1", "action", Value::Null));
    assert!(!with::<InBoundMessage>("inbound_message__v1", "error", Value::from(500)));
    assert!(!with::<InBoundMessage>("inbound_message__v1", "correlation_id", Value::from(7)));
}

#[test]
fn numeric_75_digit_id_literal_is_rejected() {
    // Unquoted 75-digit integer: lossy f64 on the wire; SDK must reject it for String ids.
    let bad = format!(r#"{{"subscribed":[{V2_ID}],"failed":[]}}"#);
    assert!(serde_json::from_str::<SubscriptionResponse>(&bad).is_err());
    let bad = format!(
        r#"{{"proxy_wallet":"a","asset":{V2_ID},"condition_id":"c","size":1.0}}"#
    );
    assert!(serde_json::from_str::<PolymarketPosition>(&bad).is_err());
}
