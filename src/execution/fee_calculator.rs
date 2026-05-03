use crate::core::Config;

#[derive(Clone)]
pub struct FeeCalculator {
    fee_rate: f64,
}

impl FeeCalculator {
    pub fn new(config: &Config) -> Self {
        Self {
            fee_rate: config.crypto_fee_rate,
        }
    }

    /// Calculate fee as a fraction of trade value at the given price.
    /// fee = fee_rate * price * (1 - price)
    pub fn calculate_fee(&self, price: f64) -> f64 {
        self.fee_rate * price * (1.0 - price)
    }

    /// Calculate net profit if the bet wins.
    /// size: dollar amount spent
    /// buy_price: price per share (e.g., 0.55)
    /// Returns net profit in dollars (payout - cost - fees)
    pub fn net_payout(&self, buy_price: f64, size: f64) -> f64 {
        let shares = size / buy_price;
        let gross_payout = shares * 1.0; // $1 per share on win
        let fee = self.calculate_fee(buy_price) * size;
        gross_payout - size - fee
    }

    /// Minimum probability edge over buy_price needed to be profitable.
    /// If fair_prob = buy_price + edge, this returns the smallest edge
    /// where expected value > 0 after fees.
    pub fn min_edge_for_profit(&self, buy_price: f64) -> f64 {
        let fee = self.calculate_fee(buy_price);
        fee // edge must exceed fee
    }
}
