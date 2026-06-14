#[cfg(test)]
mod tests{
    use crate::MarketDataConnection;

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