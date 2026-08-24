#[cfg(test)]
mod tests{
    use crate::MarketDataConnection;
    use event_listener::Listener;

    #[test]
    #[ignore]
    fn test_rtds_stream() {
        let mut conn = MarketDataConnection::new("localhost:9972");
        conn.read_data_forever();

        let sub = conn.subscribe_rtds().expect("rtds_subscribe request failed");
        assert!(sub.failed.is_empty());
        assert_eq!(sub.subscribed, vec!["RTDS_MAGIC_ID".to_string()]);

        let books = conn.get_order_book();
        let event = conn.get_order_book_event();

        // Wait for a binance-btcusdt entry to land in the order book map. The market event
        // fires on every Protocol 2 packet, not just RTDS ones, so poll in a loop rather than
        // assuming the first notification is the one we want.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let price = loop {
            let listener = event.listen();
            {
                let snapshot = books.read().unwrap();
                if let Some(btc) = snapshot.get("binance-btcusdt") {
                    break btc.asks.first().expect("expected an ask level").price;
                }
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(remaining.as_millis() > 0, "timed out waiting for a binance-btcusdt RTDS update");
            listener.wait_timeout(remaining);
        };
        println!("binance-btcusdt price: {}", price);
        assert!(price > 0.0);

        let unsub = conn.unsubscribe_rtds().expect("rtds_unsubscribe request failed");
        assert!(unsub.failed.is_empty());
        assert_eq!(unsub.unsubscribed, vec!["RTDS_MAGIC_ID".to_string()]);
    }

    #[test]
    #[ignore]
    fn test_get_positions() {
        let mut conn = MarketDataConnection::new("localhost:9972");
        conn.read_data_forever();

        let positions = conn.get_positions().expect("get_positions request failed");

        println!("Fetched {} position(s)", positions.len());
        for position in &positions {
            println!("{:?}", position);

            assert!(!position.asset.is_empty());
            assert!(!position.condition_id.is_empty());
            assert!(!position.title.is_empty());
            assert!(position.size >= 0.0);
            assert!(position.outcome_index == 0 || position.outcome_index == 1);
        }
    }

}