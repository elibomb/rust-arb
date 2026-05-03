use crate::core::Config;
use crate::core::signals::Signal;

pub struct RiskManager {
    max_position_size: f64,
    daily_loss_limit: f64,
    daily_pnl: f64,
}

impl RiskManager {
    pub fn new(config: &Config) -> Self {
        Self {
            max_position_size: config.max_position_size,
            daily_loss_limit: config.daily_loss_limit,
            daily_pnl: 0.0,
        }
    }

    pub fn validate_signal(&self, signal: &Signal) -> bool {
        if signal.size > self.max_position_size {
            return false;
        }
        if self.daily_pnl < -self.daily_loss_limit {
            return false;
        }
        if signal.confidence < 0.5 {
            return false;
        }
        true
    }

    pub fn apply_position_sizing(&self, signal: &Signal) -> Signal {
        let mut sized = signal.clone();
        // Cap at max position
        if sized.size > self.max_position_size {
            sized.size = self.max_position_size;
        }
        // Scale by confidence (simple Kelly)
        let adjusted = sized.size * sized.confidence;
        sized.size = adjusted.min(self.max_position_size);
        sized
    }

    pub fn update_pnl(&mut self, pnl_change: f64) {
        self.daily_pnl += pnl_change;
    }

    pub fn reset_daily_limits(&mut self) {
        self.daily_pnl = 0.0;
    }
}
