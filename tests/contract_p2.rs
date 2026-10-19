//! Protocol 2 (binary order book) decoder tests. Packets are built byte-exactly like
//! argus/protocol.py::transmit_mkt_data_with_protocol_2 + _classes.py::transferable_2.

use argus_polymarket::*;

const V2_ID: &str =
    "495099235152725588201991226912420825532590817323357329480139627250245959680";

/// Mirrors the Python encoder.
pub fn p2_packet(symbol: &str, csv: &str) -> Vec<u8> {
    let mut inner = format!("{:04}|{}{}L", symbol.len(), symbol, csv).into_bytes();
    assert!(inner.len() <= 9999);
    let mut out = format!("~{:04}", inner.len()).into_bytes();
    out.append(&mut inner);
    out
}

/// 10 bid pairs, 10 ask pairs, remote timestamp, argus time (as transferable_2 does).
pub fn book_csv(bids: &[(&str, &str)], asks: &[(&str, &str)], ts: &str, argus: &str) -> String {
    let mut s = String::new();
    for side in [bids, asks] {
        for i in 0..10 {
            match side.get(i) {
                Some((p, q)) => s.push_str(&format!("{p},{q},")),
                None => s.push_str("0,0,"),
            }
        }
    }
    s.push_str(&format!("{ts},{argus}"));
    s
}

fn sample() -> String {
    book_csv(
        &[("0.45", "100"), ("0.44", "250.5"), ("0.4", "7")],
        &[("0.46", "80"), ("0.47", "1234.56")],
        "1770251679393",
        "1770251679.512345",
    )
}

fn check(symbol: &str) {
    let pkt = p2_packet(symbol, &sample());
    assert!(matches!(ProtocolFns::analyse_bytes(&pkt), Ok(ProtocolKind::Protocol2)));
    let ob = ProtocolFns::bytes_to_orderbook(&pkt, None);
    assert_eq!(ob.symbol, symbol);
    assert_eq!(ob.bids.len(), 10);
    assert_eq!(ob.asks.len(), 10);
    assert_eq!((ob.bids[0].price, ob.bids[0].quantity), (0.45, 100.0));
    assert_eq!((ob.bids[1].price, ob.bids[1].quantity), (0.44, 250.5));
    assert_eq!((ob.bids[2].price, ob.bids[2].quantity), (0.4, 7.0));
    assert_eq!((ob.bids[3].price, ob.bids[3].quantity), (0.0, 0.0));
    assert_eq!((ob.asks[0].price, ob.asks[0].quantity), (0.46, 80.0));
    assert_eq!((ob.asks[1].price, ob.asks[1].quantity), (0.47, 1234.56));
    assert_eq!((ob.asks[9].price, ob.asks[9].quantity), (0.0, 0.0));
    assert_eq!(ob.remote_timestamp, 1770251679393.0);
    assert_eq!(ob.argus_timestamp, 1770251679.512345);
}

#[test]
fn p2_v1_symbol() {
    check("btc-updown-5m-1746000000-btc-updown-5m-1746000000-71932584010443157622558830267843190611298447205503976812544163380931702259144");
}

#[test]
fn p2_v2_symbol_75_digit_id() {
    let sym = format!("ticker-slug-{V2_ID}");
    assert_eq!(sym.len(), 87);
    check(&sym);
    let pkt = p2_packet(&sym, &sample());
    assert_eq!(&pkt[..5], format!("~{:04}", pkt.len() - 5).as_bytes());
    assert_eq!(&pkt[5..10], b"0087|");
}

#[test]
fn p2_decoder_ir() {
    let pkt = p2_packet("abc-def-1", &sample());
    let ir = ProtocolFns::protocol_2_decoder(&pkt).unwrap();
    assert_eq!(ir.symbol, "abc-def-1");
    assert_eq!(ir.values.len(), 42);
}

#[test]
fn p2_symbol_containing_terminator_letter_is_ok() {
    // 'L' (0x4C) inside the symbol must not truncate the packet in analyse_bytes
    check("BTC-LONG-SLUG-123");
}

#[test]
fn p2_rtds_symbol() {
    let pkt = p2_packet("binance-btcusdt", &book_csv(&[], &[("67000.12", "0")], "1", "2"));
    let ob = ProtocolFns::bytes_to_orderbook(&pkt, None);
    assert_eq!(ob.symbol, "binance-btcusdt");
    assert_eq!(ob.asks[0].price, 67000.12);
    assert_eq!(ob.asks[0].quantity, 0.0);
}

#[test]
fn p2_analyse_rejects_truncated_and_bad_terminator() {
    let pkt = p2_packet("sym", &sample());
    assert!(ProtocolFns::analyse_bytes(&pkt[..pkt.len() - 1]).is_err());
    let mut bad = pkt.clone();
    *bad.last_mut().unwrap() = b'X';
    assert!(ProtocolFns::analyse_bytes(&bad).is_err());
    let mut bad = pkt;
    bad[0] = b'!';
    assert!(ProtocolFns::analyse_bytes(&bad).is_err());
}

#[test]
#[should_panic]
fn p2_empty_remote_timestamp_panics() {
    // Contract: Argus's transferable_2 emits `market_data.get('timestamp','')`. An empty
    // timestamp yields an empty CSV field which the SDK cannot parse. Argus must never emit it.
    let csv = book_csv(&[("0.4", "1")], &[("0.5", "1")], "", "1.5");
    let pkt = p2_packet("sym", &csv);
    let _ = ProtocolFns::bytes_to_orderbook(&pkt, None);
}

#[test]
fn p1_encoder_framing() {
    let msg = OutBoundMessage::new("subscribe".into(), serde_json::json!([V2_ID]), Some("cid".into()));
    let bytes = ProtocolFns::protocol_1_encoder(&msg);
    let s = String::from_utf8(bytes.clone()).unwrap();
    assert!(s.starts_with('~'));
    let len: usize = s[1..5].parse().unwrap();
    assert_eq!(&s[5..6], "|");
    assert_eq!(s.len() - 6, len);
    assert!(matches!(ProtocolFns::analyse_bytes(&bytes), Ok(ProtocolKind::Protocol1)));
    assert!(s.contains(&format!("\"{V2_ID}\"")));
}
