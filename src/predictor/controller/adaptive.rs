use smol::channel::{Receiver, Sender};

use super::{INITIAL_TIMEOUT_SECS, NEXT_ALS_COOLDOWN_RESET, PENDING_COOLDOWN_RESET};
use crate::{
    channel_ext::ReceiverExt,
    predictor::data::{Data, Entry},
};
use std::time::Duration;

pub struct Controller {
    prediction_tx: Sender<u64>,
    user_rx: Receiver<u64>,
    als_rx: Receiver<String>,
    pending_cooldown: u8,
    pending: Option<Entry>,
    data: Data,
    stateful: bool,
    initial_brightness: Option<u64>,
    last_als: Option<String>,
    next_als: Option<String>,
    next_als_cooldown: u8,
    output_name: String,
    luma_threshold: u8,
}

impl Controller {
    pub fn new(
        prediction_tx: Sender<u64>,
        user_rx: Receiver<u64>,
        als_rx: Receiver<String>,
        stateful: bool,
        output_name: &str,
        luma_threshold: u8,
    ) -> Self {
        let data = if stateful {
            Data::load(output_name)
        } else {
            Data::new(output_name)
        };

        Self {
            prediction_tx,
            user_rx,
            als_rx,
            pending_cooldown: 0,
            pending: None,
            data,
            stateful,
            initial_brightness: None,
            last_als: None,
            next_als: None,
            next_als_cooldown: 0,
            output_name: output_name.to_string(),
            luma_threshold,
        }
    }

    pub async fn adjust(&mut self, luma: u8) {
        if self.last_als.is_none() {
            // ALS controller is expected to send the initial value on this channel asap
            self.last_als = Some(
                self.als_rx
                    .recv_or_panic_after_timeout(Duration::from_secs(INITIAL_TIMEOUT_SECS))
                    .await
                    .expect("als_rx closed unexpectedly"),
            );

            // Brightness controller is expected to send the initial value on this channel asap
            let initial_brightness = self
                .user_rx
                .recv_or_panic_after_timeout(Duration::from_secs(INITIAL_TIMEOUT_SECS))
                .await
                .expect("user_rx closed unexpectedly");

            // If there are no learned entries yet, we will use this as the first data point,
            // assuming that user is happy with the current brightness settings
            if self.data.entries.is_empty() {
                self.initial_brightness = Some(initial_brightness);
            };
        }

        match self
            .als_rx
            .recv_maybe_last()
            .await
            .expect("als_rx closed unexpectedly")
        {
            new_als @ Some(_) if self.next_als != new_als => {
                self.next_als = new_als;
                self.next_als_cooldown = NEXT_ALS_COOLDOWN_RESET;
            }
            _ if self.next_als_cooldown > 1 => {
                self.next_als_cooldown -= 1;
            }
            _ if self.next_als_cooldown == 1 => {
                self.next_als_cooldown = 0;
                self.last_als = self.next_als.take();
            }
            _ => {}
        }

        let lux = &self.last_als.clone().expect("ALS value must be known");
        self.process(lux, luma).await;
    }

    async fn process(&mut self, lux: &str, luma: u8) {
        let initial_brightness = self.initial_brightness.take();
        let user_changed_brightness = self
            .user_rx
            .recv_maybe_last()
            .await
            .expect("user_rx closed unexpectedly")
            .or(initial_brightness);

        if let Some(brightness) = user_changed_brightness {
            self.pending = match &self.pending {
                // First time we notice user adjusting brightness, freeze lux and luma...
                None => Some(Entry::new(lux, luma, brightness)),
                // ... but as user keeps changing brightness,
                // allow some time for them to reach the desired brightness level for the pending lux and luma
                Some(Entry { lux, luma, .. }) => Some(Entry::new(lux, *luma, brightness)),
            };
            // Every time user changed brightness, reset the cooldown period
            self.pending_cooldown = PENDING_COOLDOWN_RESET;
        } else if self.pending_cooldown > 0 {
            self.pending_cooldown -= 1;
        } else if self.pending.is_some() {
            self.learn();
        } else {
            self.predict(lux, luma).await;
        }
    }

    fn learn(&mut self) {
        let pending = self.pending.take().expect("No pending entry to learn");
        log::debug!("[{}] Learning {pending:?}", self.output_name);

        self.data.entries.retain(|entry| {
            // Keep data entries that are either:
            // 1. In a different environment (different lux)
            // 2. Same environment but luma diff >= 5
            let different_env = entry.lux != pending.lux;
            let luma_diff = (entry.luma as i16 - pending.luma as i16).abs();
            let sufficient_luma_diff =
                entry.lux == pending.lux && luma_diff >= self.luma_threshold as i16;

            different_env || sufficient_luma_diff
        });

        self.data.entries.push(pending);

        self.data
            .entries
            .sort_unstable_by(|x, y| x.lux.cmp(&y.lux).then(x.luma.cmp(&y.luma)));

        if self.stateful {
            self.data.save().expect("Unable to save data");
        }
    }

    async fn predict(&mut self, lux: &str, luma: u8) {
        if let Some(prediction) = super::interpolate(&self.data.entries, lux, luma) {
            log::trace!(
                "[{}] Prediction: {prediction} (lux: {lux}, luma: {luma})",
                self.output_name
            );
            self.prediction_tx
                .send(prediction)
                .await
                .expect("Unable to send predicted brightness value, channel is dead");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use macro_rules_attribute::apply;
    use smol::channel;
    use smol_macros::test;

    const ALS_DARK: &str = "dark";
    const ALS_DIM: &str = "dim";
    const ALS_BRIGHT: &str = "bright";

    async fn setup() -> Result<(Controller, Sender<u64>, Receiver<u64>)> {
        let (als_tx, als_rx) = channel::bounded(128);
        let (user_tx, user_rx) = channel::bounded(128);
        let (prediction_tx, prediction_rx) = channel::bounded(128);
        als_tx.send(ALS_BRIGHT.to_string()).await?;
        user_tx.send(0).await?;
        let controller = Controller::new(prediction_tx, user_rx, als_rx, false, "Dell 1", 5);
        Ok((controller, user_tx, prediction_rx))
    }

    #[apply(test!)]
    async fn test_process_first_user_change() -> Result<()> {
        let (mut controller, user_tx, _) = setup().await?;

        // User changes brightness to value 33 for a given lux and luma
        user_tx.send(33).await?;
        controller.process(ALS_DIM, 66).await;

        assert_eq!(Some(Entry::new(ALS_DIM, 66, 33)), controller.pending);
        assert_eq!(PENDING_COOLDOWN_RESET, controller.pending_cooldown);

        Ok(())
    }

    #[apply(test!)]
    async fn test_process_several_continuous_user_changes() -> Result<()> {
        let (mut controller, user_tx, _) = setup().await?;

        // User initiates brightness change for a given lux and luma to value 33...
        user_tx.send(33).await?;
        controller.process(ALS_DIM, 66).await;
        // then quickly continues increasing it to 34 (while lux and luma might already be different)...
        user_tx.send(34).await?;
        controller.process(ALS_BRIGHT, 36).await;
        // and even faster to 36 (which is the indended brightness value they wish to learn for the initial lux and luma)
        user_tx.send(35).await?;
        user_tx.send(36).await?;
        controller.process(ALS_DARK, 16).await;

        assert_eq!(Some(Entry::new(ALS_DIM, 66, 36)), controller.pending);
        assert_eq!(PENDING_COOLDOWN_RESET, controller.pending_cooldown);

        Ok(())
    }

    #[apply(test!)]
    async fn test_process_learns_user_change_after_cooldown() -> Result<()> {
        let (mut controller, user_tx, _) = setup().await?;

        // User changes brightness to a desired value
        user_tx.send(33).await?;
        controller.process(ALS_DIM, 66).await;
        user_tx.send(33).await?;
        controller.process(ALS_BRIGHT, 36).await;
        user_tx.send(35).await?;
        controller.process(ALS_DARK, 16).await;

        for i in 1..=PENDING_COOLDOWN_RESET {
            // User doesn't change brightness anymore, so even if lux or luma change, we are in cooldown period
            controller.process(ALS_BRIGHT, i).await;
            assert_eq!(PENDING_COOLDOWN_RESET - i, controller.pending_cooldown);
            assert_eq!(Some(Entry::new(ALS_DIM, 66, 35)), controller.pending);
        }

        // One final process will trigger the learning
        controller.process(ALS_DARK, 17).await;

        assert_eq!(None, controller.pending);
        assert_eq!(0, controller.pending_cooldown);
        assert_eq!(vec![Entry::new(ALS_DIM, 66, 35)], controller.data.entries);

        Ok(())
    }

    // If user configured brightness value in certain conditions (amount of light around, screen contents),
    // how changes in environment or screen contents can affect the desired brightness level:
    //
    // |                 | darker env      | same env         | brighter env     |
    // | darker screen   | any             | same or brighter | same or brighter |
    // | same screen     | same or dimmer  | only same        | same or brighter |
    // | brighter screen | same or dimmer  | same or dimmer   | any              |
    //
    // *UPDATE*: experimenting with not changing other envs

    #[apply(test!)]
    async fn test_learn_data_cleanup() -> Result<()> {
        let (mut controller, _, _) = setup().await?;

        let pending = Entry::new(ALS_DIM, 20, 30);

        // Create test entries covering all scenarios
        let mut test_entries = Vec::new();

        // Different environments (should be kept regardless of luma)
        for luma in 15..=25 {
            test_entries.push(Entry::new(ALS_DARK, luma, 100));
            test_entries.push(Entry::new(ALS_BRIGHT, luma, 200));
        }

        // Same environment (ALS_DIM) - entries with luma difference >= 5 (should be kept)
        test_entries.push(Entry::new(ALS_DIM, 10, 50)); // diff = 10
        test_entries.push(Entry::new(ALS_DIM, 15, 60)); // diff = 5
        test_entries.push(Entry::new(ALS_DIM, 25, 70)); // diff = 5
        test_entries.push(Entry::new(ALS_DIM, 30, 80)); // diff = 10

        // Same environment (ALS_DIM) - entries with luma difference < 5 (should be deleted)
        let to_be_deleted = vec![
            Entry::new(ALS_DIM, 16, 90), // diff = 4
            Entry::new(ALS_DIM, 17, 91), // diff = 3
            Entry::new(ALS_DIM, 18, 92), // diff = 2
            Entry::new(ALS_DIM, 19, 93), // diff = 1
            Entry::new(ALS_DIM, 20, 94), // diff = 0 (exact same luma)
            Entry::new(ALS_DIM, 21, 95), // diff = 1
            Entry::new(ALS_DIM, 22, 96), // diff = 2
            Entry::new(ALS_DIM, 23, 97), // diff = 3
            Entry::new(ALS_DIM, 24, 98), // diff = 4
        ];
        test_entries.extend(to_be_deleted.clone());

        controller.data.entries = test_entries;
        controller.pending = Some(pending);

        controller.learn();

        // Check that all entries with different lux were kept
        for luma in 15..=25 {
            assert!(controller
                .data
                .entries
                .contains(&Entry::new(ALS_DARK, luma, 100)));
            assert!(controller
                .data
                .entries
                .contains(&Entry::new(ALS_BRIGHT, luma, 200)));
        }

        // Check that same-env entries with sufficient luma difference were kept
        assert!(controller
            .data
            .entries
            .contains(&Entry::new(ALS_DIM, 10, 50)));
        assert!(controller
            .data
            .entries
            .contains(&Entry::new(ALS_DIM, 15, 60)));
        assert!(controller
            .data
            .entries
            .contains(&Entry::new(ALS_DIM, 25, 70)));
        assert!(controller
            .data
            .entries
            .contains(&Entry::new(ALS_DIM, 30, 80)));

        // Check that same-env entries with insufficient luma difference were deleted
        for entry in &to_be_deleted {
            assert!(!controller.data.entries.contains(entry));
        }

        // Check that the pending entry was added
        assert!(controller
            .data
            .entries
            .contains(&Entry::new(ALS_DIM, 20, 30)));

        // Verify total count: kept entries + pending entry
        let kept_count = 11 * 2 + 4; // 11 lumas * 2 different lux + 4 same-env kept
        assert_eq!(kept_count + 1, controller.data.entries.len());

        Ok(())
    }

    #[apply(test!)]
    async fn test_predict_no_data_points() -> Result<()> {
        let (mut controller, _, prediction_rx) = setup().await?;
        controller.data.entries = vec![];

        // predict() should not be called with no data, but just in case confirm we don't panic
        controller.predict(ALS_DIM, 20).await;

        assert!(prediction_rx.try_recv().is_err());

        Ok(())
    }

    #[apply(test!)]
    async fn test_predict_no_data_points_for_current_als_profile() -> Result<()> {
        let (mut controller, _, prediction_rx) = setup().await?;
        controller.data.entries = vec![
            Entry::new(ALS_DARK, 50, 100),
            Entry::new(ALS_BRIGHT, 60, 100),
        ];

        // predict() should not be called with no data, but just in case confirm we don't panic
        controller.predict(ALS_DIM, 20).await;

        assert!(prediction_rx.try_recv().is_err());

        Ok(())
    }

    #[apply(test!)]
    async fn test_predict_one_data_point() -> Result<()> {
        let (mut controller, _, prediction_rx) = setup().await?;
        controller.data.entries = vec![Entry::new(ALS_DIM, 10, 15)];

        controller.predict(ALS_DIM, 20).await;

        assert_eq!(15, prediction_rx.try_recv()?);
        Ok(())
    }

    #[apply(test!)]
    async fn test_predict_known_conditions() -> Result<()> {
        let (mut controller, _, prediction_rx) = setup().await?;
        controller.data.entries = vec![Entry::new(ALS_DIM, 10, 15), Entry::new(ALS_DIM, 20, 30)];

        controller.predict(ALS_DIM, 20).await;

        assert_eq!(30, prediction_rx.try_recv()?);
        Ok(())
    }

    #[apply(test!)]
    async fn test_predict_approximate() -> Result<()> {
        let (mut controller, _, prediction_rx) = setup().await?;
        controller.data.entries = vec![
            Entry::new(ALS_DIM, 10, 15),
            Entry::new(ALS_DIM, 20, 30),
            Entry::new(ALS_DIM, 100, 100),
        ];

        // Approximated using weighted distance to all known points:
        // dist1 = sqrt((x1 - x2)^2 + (y1 - y2)^2)
        // weight1 = (1/dist1) / (1/dist1 + 1/dist2 + 1/dist3)
        // prediction = weight1*brightness1 + weight2*brightness2 + weight3*brightness
        controller.predict(ALS_DIM, 50).await;

        assert_eq!(43, prediction_rx.try_recv()?);
        Ok(())
    }

    #[apply(test!)]
    async fn test_predict_only_uses_data_for_current_als_profile() -> Result<()> {
        let (mut controller, _, prediction_rx) = setup().await?;
        controller.data.entries = vec![
            Entry::new(ALS_DIM, 10, 15),
            Entry::new(ALS_DIM, 20, 30),
            Entry::new(ALS_DIM, 100, 100),
            Entry::new(ALS_DARK, 50, 100),
            Entry::new(ALS_BRIGHT, 51, 100),
        ];

        controller.predict(ALS_DIM, 50).await;

        assert_eq!(43, prediction_rx.try_recv()?);
        Ok(())
    }
}
