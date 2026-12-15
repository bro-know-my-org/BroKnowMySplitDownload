//! Per-transfer feedback based on ordered bytes consumed, including backpressure.
use tokio::time::Instant;

pub(super) struct Controller {
    start: Instant,
    bytes: u64,
    samples: usize,
    trial: Option<(usize, f64)>,
    cooldown: usize,
    retries: u64,
}

impl Controller {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            bytes: 0,
            samples: 0,
            trial: None,
            cooldown: 0,
            retries: 0,
        }
    }

    pub fn observe(&mut self, width: usize, limit: usize, bytes: u64, retries: u64) -> usize {
        if retries != self.retries {
            self.retries = retries;
            self.trial = None;
            self.cooldown = 2;
            self.reset();
            return (width / 2).max(1);
        }
        self.bytes += bytes;
        self.samples += 1;
        if self.samples < 2 * width {
            return width;
        }
        let rate = self.bytes as f64 / self.start.elapsed().as_secs_f64().max(1e-6);
        self.reset();
        if self.cooldown != 0 {
            self.cooldown -= 1;
            return width;
        }
        // Retain a wider queue only if two windows yielded meaningful gain.
        if let Some((previous, baseline)) = self.trial.take()
            && rate < 1.1 * baseline
        {
            self.cooldown = 3;
            return previous;
        }
        if width < limit {
            self.trial = Some((width, rate));
        }
        (2 * width).min(limit)
    }

    fn reset(&mut self) {
        self.start = Instant::now();
        self.samples = 0;
        self.bytes = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{Duration, advance};

    #[tokio::test(start_paused = true)]
    async fn plateau_rolls_back_and_errors_reduce_width() {
        for (millis, expected) in [(100, 2), (50, 8)] {
            let mut controller = Controller::new();
            let mut w = 2;
            for _ in 0..4 {
                advance(Duration::from_millis(100)).await;
                w = controller.observe(w, 8, 1024, 0);
            }
            assert_eq!(w, 4);
            for _ in 0..8 {
                advance(Duration::from_millis(millis)).await;
                w = controller.observe(w, 8, 1024, 0);
            }
            assert_eq!(w, expected);
            assert_eq!(controller.observe(w, 8, 1024, 1), w / 2);
        }
    }
}
