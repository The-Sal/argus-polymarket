//! End-to-end P1/P2 framing test against an in-process mock Argus on a random localhost port.
//! Uses only the public SDK API.

use argus_polymarket::*;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

const V2_ID: &str =
    "495099235152725588201991226912420825532590817323357329480139627250245959680";

fn fixture(name: &str) -> Value {
    let p = format!("{}/tests/fixtures/{}.json", env!("CARGO_MANIFEST_DIR"), name);
    serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap()
}

fn p1_frame(v: &Value) -> Vec<u8> {
    let body = serde_json::to_string(v).unwrap();
    format!("~{:04}|{}", body.len(), body).into_bytes() // byte length, like the SDK/Python
}

fn p2_frame(symbol: &str) -> Vec<u8> {
    let mut csv = String::new();
    for i in 0..20 {
        csv.push_str(&format!("0.{:02},{},", 10 + i, 100 + i));
    }
    csv.push_str("1770251679393,1770251679.5");
    let inner = format!("{:04}|{}{}L", symbol.len(), symbol, csv);
    format!("~{:04}{}", inner.len(), inner).into_bytes()
}

fn read_request(s: &mut TcpStream) -> Option<Value> {
    let mut head = [0u8; 6];
    s.read_exact(&mut head).ok()?;
    assert_eq!(head[0], b'~');
    assert_eq!(head[5], b'|');
    let len: usize = std::str::from_utf8(&head[1..5]).unwrap().parse().unwrap();
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).ok()?;
    Some(serde_json::from_slice(&body).expect("client sent invalid JSON"))
}

fn respond(action: &str, data: &Value, cid: &Value) -> Value {
    json!({"action": action, "data": data, "error": null, "compressed": false, "correlation_id": cid})
}

fn spawn_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        // unsolicited P2 push using a v2 symbol
        s.write_all(&p2_frame(&format!("ticker-slug-{V2_ID}"))).unwrap();
        while let Some(req) = read_request(&mut s) {
            let action = req["action"].as_str().unwrap().to_string();
            let cid = req["correlation_id"].clone();
            assert!(cid.is_string(), "client must send a string correlation_id");
            // the SDK registers its listener after sending; give it time
            thread::sleep(Duration::from_millis(250));
            match action.as_str() {
                "subscribe" => {
                    assert_eq!(req["data"][0], V2_ID, "ids must be sent as JSON strings");
                    // push message (control) first, then reply, coalesced in one write
                    let mut out = p1_frame(&json!({"action": "notification",
                        "data": {"msg": "hello } L"}, "error": null, "compressed": false}));
                    out.extend(p1_frame(&respond(&action, &fixture("subscription__v2"), &cid)));
                    s.write_all(&out).unwrap();
                }
                "get_positions" => {
                    let mut pos = fixture("position__v2");
                    pos["title"] = "Will Zoë win? \u{1F680} {braces} LLL".into(); // multibyte
                    let frame = p1_frame(&respond(&action, &json!([pos, fixture("position__v1")]), &cid));
                    // fragment the write mid-packet
                    let cut = frame.len() / 2;
                    s.write_all(&frame[..cut]).unwrap();
                    s.flush().unwrap();
                    thread::sleep(Duration::from_millis(100));
                    s.write_all(&frame[cut..]).unwrap();
                }
                "fetch_clob_id_information" => {
                    s.write_all(&p1_frame(&respond(&action, &fixture("clob_info__v2"), &cid))).unwrap();
                }
                "place_order" => {
                    s.write_all(&p1_frame(&respond(&action, &fixture("order_placed__v2"), &cid))).unwrap();
                }
                "get_orders" => {
                    s.write_all(&p1_frame(&respond(&action, &json!([fixture("order__v2")]), &cid))).unwrap();
                }
                other => panic!("unexpected action {other}"),
            }
        }
    });
    addr
}

#[test]
fn p1_p2_framing_against_mock_server() {
    let addr = spawn_server();
    let mut conn = MarketDataConnection::new(&addr);
    conn.read_data_forever();

    let sub = conn.subscribe_to_instrument(V2_ID).expect("subscribe");
    assert_eq!(sub.subscribed[0], V2_ID);

    // control push routed to the system buffer, not consumed as a response
    let pushed = conn.get_sys_msgs().write().unwrap().drain();
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].action, "notification");

    // unsolicited P2 packet landed in the book under the v2 symbol
    let books = conn.get_order_book();
    let snap = books.read().unwrap();
    let ob = snap.get(&format!("ticker-slug-{V2_ID}")).expect("v2 symbol in order book");
    assert_eq!(ob.bids.len(), 10);
    assert_eq!(ob.bids[0].price, 0.10);
    assert_eq!(ob.remote_timestamp, 1770251679393.0);
    drop(snap);

    let positions = conn.get_positions().expect("positions (fragmented, multibyte, nested braces)");
    assert_eq!(positions.len(), 2);
    assert_eq!(positions[0].asset, V2_ID);
    assert_eq!(positions[0].title, "Will Zoë win? \u{1F680} {braces} LLL");

    let info = conn.fetch_clob_id_information(V2_ID).expect("clob info");
    assert_eq!(info.aot_p2_symbol, format!("ticker-slug-{V2_ID}"));

    let placed = conn
        .place_order(PlaceOrder::new(V2_ID, 0.55, 10.0, OrderSide::Buy, None))
        .expect("place_order");
    assert_eq!(placed.order_id, format!("0x{V2_ID}"));

    let orders = conn.get_orders().expect("orders");
    assert_eq!(orders[0].asset_id, V2_ID);
}
