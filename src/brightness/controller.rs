use smol::channel::{Receiver, Sender};
use smol::Timer;

use crate::channel_ext::ReceiverExt;

use super::Brightness;
use std::time::Duration;

const TRANSITION_DURATION_MS: u64 = 3000;
// ex: 1000ms / 60fps = ~16ms
const TRANSITION_STEP_INTERVAL_MS: u64 = 10; // Minimum delay between brightness updates
const WAITING_SLEEP_MS: u64 = 100;

pub struct Controller {
    brightness: Brightness,
    user_tx: Sender<u64>,
    prediction_rx: Receiver<u64>,
    current: Option<u64>,
    target: Option<Target>,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
struct Target {
    desired: u64,
    step: i64,
    step_delay_ms: u64,
}

impl Target {
    fn reached(&self, current: u64) -> bool {
        (self.step > 0 && current >= self.desired) || (self.step < 0 && current <= self.desired)
    }
}

impl Controller {
    pub fn new(brightness: Brightness, user_tx: Sender<u64>, prediction_rx: Receiver<u64>) -> Self {
        Self {
            brightness,
            user_tx,
            prediction_rx,
            current: None,
            target: None,
        }
    }

    pub async fn run(&mut self) {
        loop {
            self.step().await;
        }
    }

    async fn step(&mut self) {
        match self.brightness.get().await {
            Ok(new_brightness) => {
                let predicted_value = self
                    .prediction_rx
                    .recv_maybe_last()
                    .await
                    .expect("prediction_rx closed unexpectedly");

                if Some(new_brightness) != self.current {
                    return self.update_current(new_brightness).await;
                }

                if let Some(desired) = predicted_value {
                    self.update_target(desired);
                }

                if self.target.is_some() {
                    return self.transition().await;
                }
            }
            Err(err) => log::error!("Unable to get brightness value: {:?}", err),
        };

        Timer::after(Duration::from_millis(WAITING_SLEEP_MS)).await;
    }

    async fn update_current(&mut self, new_brightness: u64) {
        self.current = Some(new_brightness);
        self.user_tx
            .send(new_brightness)
            .await
            .expect("Unable to send new brightness value set by user, channel is dead");
        self.target = None;
    }

    fn update_target(&mut self, desired: u64) {
        match (&self.target, self.current) {
            (Some(old_target), _) if old_target.desired == desired => (),
            (_, Some(current)) if desired == current => (),
            (_, Some(current)) => {
                let diff = desired.abs_diff(current);
                let max_steps = (TRANSITION_DURATION_MS / TRANSITION_STEP_INTERVAL_MS).max(1);
                let num_steps = diff.min(max_steps).max(1);
                let step_size = diff.div_ceil(num_steps);
                let step_delay_ms =
                    (TRANSITION_DURATION_MS / num_steps).max(TRANSITION_STEP_INTERVAL_MS);

                let step = if desired > current {
                    step_size as i64
                } else {
                    -(step_size as i64)
                };
                self.target = Some(Target {
                    desired,
                    step,
                    step_delay_ms,
                });
            }
            _ => unreachable!("Current value cannot be None at this point"),
        };
    }

    async fn transition(&mut self) {
        match (&self.target, self.current) {
            (Some(target), Some(current)) => {
                if target.reached(current) {
                    self.target = None;
                } else {
                    let new_value = current.saturating_add_signed(target.step);
                    let delay_ms = target.step_delay_ms;
                    match self.brightness.set(new_value).await {
                        Ok(set_value) => {
                            if set_value == current {
                                log::warn!("Unable to change brightness from {current} to {new_value}, please report if you know how to reproduce this");
                            }
                            self.current = Some(set_value);
                        }
                        Err(err) => log::error!(
                            "Unable to set brightness to value '{}': {:?}",
                            new_value,
                            err
                        ),
                    };
                    Timer::after(Duration::from_millis(delay_ms)).await;
                }
            }
            _ => unreachable!("Current and target values cannot be None at this point"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use smol::channel::unbounded;

    /// Helper to create a Controller with mock brightness
    fn setup_with_mock(get: Vec<u64>, set: Vec<u64>) -> (Controller, Receiver<u64>, Sender<u64>) {
        let brightness = Brightness::Mock { get, set };
        let (user_tx, user_rx) = unbounded();
        let (prediction_tx, prediction_rx) = unbounded();
        let controller = Controller::new(brightness, user_tx, prediction_rx);
        (controller, user_rx, prediction_tx)
    }

    mod target_reached {
        use super::*;

        #[test]
        fn returns_true_when_increasing_and_at_target() {
            let target = Target {
                desired: 100,
                step: 10,
                step_delay_ms: 10,
            };
            assert!(target.reached(100));
        }

        #[test]
        fn returns_true_when_increasing_and_past_target() {
            let target = Target {
                desired: 100,
                step: 10,
                step_delay_ms: 10,
            };
            assert!(target.reached(110));
        }

        #[test]
        fn returns_false_when_increasing_and_below_target() {
            let target = Target {
                desired: 100,
                step: 10,
                step_delay_ms: 10,
            };
            assert!(!target.reached(90));
        }

        #[test]
        fn returns_true_when_decreasing_and_at_target() {
            let target = Target {
                desired: 50,
                step: -10,
                step_delay_ms: 10,
            };
            assert!(target.reached(50));
        }

        #[test]
        fn returns_true_when_decreasing_and_below_target() {
            let target = Target {
                desired: 50,
                step: -10,
                step_delay_ms: 10,
            };
            assert!(target.reached(40));
        }

        #[test]
        fn returns_false_when_decreasing_and_above_target() {
            let target = Target {
                desired: 50,
                step: -10,
                step_delay_ms: 10,
            };
            assert!(!target.reached(60));
        }

        #[test]
        fn handles_edge_case_at_zero() {
            let target = Target {
                desired: 0,
                step: -5,
                step_delay_ms: 10,
            };
            assert!(target.reached(0));
        }
    }

    mod update_target {
        use super::*;

        #[test]
        fn does_nothing_when_target_already_set_to_same_value() {
            let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
            controller.current = Some(50);
            let original_target = Target {
                desired: 100,
                step: 3,
                step_delay_ms: 15,
            };
            controller.target = Some(original_target);

            controller.update_target(100);

            assert_eq!(controller.target, Some(original_target));
        }

        #[test]
        fn does_nothing_when_desired_equals_current() {
            let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
            controller.current = Some(50);
            controller.target = None;

            controller.update_target(50);

            assert!(controller.target.is_none());
        }

        #[test]
        fn sets_positive_step_when_increasing() {
            let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
            controller.current = Some(50);

            controller.update_target(100);

            let target = controller.target.unwrap();
            assert_eq!(target.desired, 100);
            assert!(target.step > 0);
        }

        #[test]
        fn sets_negative_step_when_decreasing() {
            let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
            controller.current = Some(100);

            controller.update_target(50);

            let target = controller.target.unwrap();
            assert_eq!(target.desired, 50);
            assert!(target.step < 0);
        }

        #[test]
        fn calculates_correct_step_for_large_difference() {
            let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
            controller.current = Some(0);

            controller.update_target(100);

            let target = controller.target.unwrap();

            // Calculate expected values using the same formula as the implementation
            let diff = 100u64;
            let max_steps = (TRANSITION_DURATION_MS / TRANSITION_STEP_INTERVAL_MS).max(1);
            let num_steps = diff.min(max_steps).max(1);
            let expected_step = diff.div_ceil(num_steps) as i64;
            let expected_delay =
                (TRANSITION_DURATION_MS / num_steps).max(TRANSITION_STEP_INTERVAL_MS);

            assert_eq!(target.step, expected_step);
            assert_eq!(target.step_delay_ms, expected_delay);
        }

        #[test]
        fn calculates_correct_step_for_small_difference() {
            // diff = 10, num_steps = 10, step_size = 1
            let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
            controller.current = Some(50);

            controller.update_target(60);

            let target = controller.target.unwrap();
            assert_eq!(target.step, 1);
            assert_eq!(target.step_delay_ms, TRANSITION_DURATION_MS / 10);
        }

        #[test]
        fn calculates_correct_step_for_single_step_difference() {
            // diff = 1, num_steps = 1, step_size = 1
            let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
            controller.current = Some(50);

            controller.update_target(51);

            let target = controller.target.unwrap();
            assert_eq!(target.step, 1);
        }

        #[test]
        fn replaces_old_target_with_new_desired() {
            let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
            controller.current = Some(50);
            controller.target = Some(Target {
                desired: 100,
                step: 5,
                step_delay_ms: 10,
            });

            controller.update_target(75);

            let target = controller.target.unwrap();
            assert_eq!(target.desired, 75);
        }
    }

    mod update_current {
        use super::*;

        #[test]
        fn sets_current_value() {
            smol::block_on(async {
                let (mut controller, _user_rx, _prediction_tx) = setup_with_mock(vec![], vec![]);

                controller.update_current(75).await;

                assert_eq!(controller.current, Some(75));
            });
        }

        #[test]
        fn sends_value_to_user_channel() {
            smol::block_on(async {
                let (mut controller, user_rx, _prediction_tx) = setup_with_mock(vec![], vec![]);

                controller.update_current(75).await;

                assert_eq!(user_rx.try_recv().unwrap(), 75);
            });
        }

        #[test]
        fn clears_existing_target() {
            smol::block_on(async {
                let (mut controller, _user_rx, _prediction_tx) = setup_with_mock(vec![], vec![]);
                controller.target = Some(Target {
                    desired: 100,
                    step: 5,
                    step_delay_ms: 10,
                });

                controller.update_current(75).await;

                assert!(controller.target.is_none());
            });
        }
    }

    mod transition {
        use super::*;

        #[test]
        fn clears_target_when_reached_exactly() {
            smol::block_on(async {
                let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
                controller.current = Some(100);
                controller.target = Some(Target {
                    desired: 100,
                    step: 10,
                    step_delay_ms: 10,
                });

                controller.transition().await;

                assert!(controller.target.is_none());
            });
        }

        #[test]
        fn clears_target_when_overshot() {
            smol::block_on(async {
                let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);
                controller.current = Some(105);
                controller.target = Some(Target {
                    desired: 100,
                    step: 10,
                    step_delay_ms: 10,
                });

                controller.transition().await;

                assert!(controller.target.is_none());
            });
        }

        #[test]
        fn increments_brightness_when_increasing() {
            smol::block_on(async {
                let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![60]);
                controller.current = Some(50);
                controller.target = Some(Target {
                    desired: 100,
                    step: 10,
                    step_delay_ms: 10,
                });

                controller.transition().await;

                assert_eq!(controller.current, Some(60));
            });
        }

        #[test]
        fn decrements_brightness_when_decreasing() {
            smol::block_on(async {
                let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![40]);
                controller.current = Some(50);
                controller.target = Some(Target {
                    desired: 20,
                    step: -10,
                    step_delay_ms: 10,
                });

                controller.transition().await;

                assert_eq!(controller.current, Some(40));
            });
        }

        #[test]
        fn keeps_target_when_not_reached() {
            smol::block_on(async {
                let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![60]);
                controller.current = Some(50);
                let target = Target {
                    desired: 100,
                    step: 10,
                    step_delay_ms: 10,
                };
                controller.target = Some(target);

                controller.transition().await;

                assert_eq!(controller.target, Some(target));
            });
        }

        #[test]
        fn handles_saturating_add_at_zero() {
            smol::block_on(async {
                let (mut controller, _, _prediction_tx) = setup_with_mock(vec![], vec![0]);
                controller.current = Some(5);
                controller.target = Some(Target {
                    desired: 0,
                    step: -10,
                    step_delay_ms: 10,
                });

                controller.transition().await;

                // saturating_add_signed(5, -10) = 0 (not negative)
                assert_eq!(controller.current, Some(0));
            });
        }
    }

    mod step_integration {
        use super::*;

        #[test]
        fn initializes_current_on_first_run() {
            smol::block_on(async {
                let (mut controller, user_rx, prediction_tx) = setup_with_mock(vec![50], vec![]);
                prediction_tx.send(50).await.unwrap();

                controller.step().await;

                assert_eq!(controller.current, Some(50));
                assert_eq!(user_rx.try_recv().unwrap(), 50);
            });
        }

        #[test]
        fn detects_external_brightness_change() {
            smol::block_on(async {
                let (mut controller, user_rx, prediction_tx) = setup_with_mock(vec![75], vec![]);
                controller.current = Some(50);
                prediction_tx.send(60).await.unwrap();

                controller.step().await;

                assert_eq!(controller.current, Some(75));
                assert_eq!(user_rx.try_recv().unwrap(), 75);
            });
        }

        #[test]
        fn clears_target_on_external_brightness_change() {
            smol::block_on(async {
                let (mut controller, _user_rx, prediction_tx) = setup_with_mock(vec![75], vec![]);
                controller.current = Some(50);
                controller.target = Some(Target {
                    desired: 100,
                    step: 5,
                    step_delay_ms: 10,
                });
                prediction_tx.send(60).await.unwrap();

                controller.step().await;

                assert!(controller.target.is_none());
            });
        }

        #[test]
        fn sets_target_and_transitions_on_prediction() {
            smol::block_on(async {
                let current = 50u64;
                let desired = 100u64;
                let diff = desired.abs_diff(current);
                let max_steps = (TRANSITION_DURATION_MS / TRANSITION_STEP_INTERVAL_MS).max(1);
                let num_steps = diff.min(max_steps).max(1);
                let step = diff.div_ceil(num_steps);
                let expected_new_brightness = current + step;

                let (mut controller, _, prediction_tx) =
                    setup_with_mock(vec![current], vec![expected_new_brightness]);
                controller.current = Some(current);
                prediction_tx.send(desired).await.unwrap();

                controller.step().await;

                let target = controller.target.unwrap();
                assert_eq!(target.desired, desired);
                assert_eq!(target.step, step as i64);
                assert_eq!(controller.current, Some(expected_new_brightness));
            });
        }

        #[test]
        fn continues_existing_transition() {
            smol::block_on(async {
                let (mut controller, _, prediction_tx) = setup_with_mock(vec![60], vec![70]);
                controller.current = Some(60);
                controller.target = Some(Target {
                    desired: 100,
                    step: 10,
                    step_delay_ms: 10,
                });
                prediction_tx.send(100).await.unwrap(); // Same as current target

                controller.step().await;

                assert_eq!(controller.current, Some(70));
                assert!(controller.target.is_some());
            });
        }

        #[test]
        fn ignores_prediction_when_brightness_changed_externally() {
            smol::block_on(async {
                let (mut controller, user_rx, prediction_tx) = setup_with_mock(vec![80], vec![]);
                controller.current = Some(50);
                prediction_tx.send(100).await.unwrap();

                controller.step().await;

                assert_eq!(controller.current, Some(80));
                assert!(controller.target.is_none());
                assert_eq!(user_rx.try_recv().unwrap(), 80);
            });
        }

        #[test]
        fn completes_transition_at_target() {
            smol::block_on(async {
                let (mut controller, _, prediction_tx) = setup_with_mock(vec![100], vec![]);
                controller.current = Some(100);
                controller.target = Some(Target {
                    desired: 100,
                    step: 5,
                    step_delay_ms: 10,
                });
                prediction_tx.send(100).await.unwrap();

                controller.step().await;

                assert!(controller.target.is_none());
                assert_eq!(controller.current, Some(100));
            });
        }

        #[test]
        fn updates_target_mid_transition() {
            smol::block_on(async {
                let current = 50u64;
                let new_desired = 75u64;
                let diff = new_desired.abs_diff(current);
                let max_steps = (TRANSITION_DURATION_MS / TRANSITION_STEP_INTERVAL_MS).max(1);
                let num_steps = diff.min(max_steps).max(1);
                let step = diff.div_ceil(num_steps);
                let expected_new_brightness = current + step;

                let (mut controller, _, prediction_tx) =
                    setup_with_mock(vec![current], vec![expected_new_brightness]);
                controller.current = Some(current);
                controller.target = Some(Target {
                    desired: 100,
                    step: 5,
                    step_delay_ms: 10,
                });
                prediction_tx.send(new_desired).await.unwrap();

                controller.step().await;

                let target = controller.target.unwrap();
                assert_eq!(target.desired, new_desired);
            });
        }
    }

    mod controller_new {
        use super::*;

        #[test]
        fn initializes_with_none_values() {
            let (controller, _, _prediction_tx) = setup_with_mock(vec![], vec![]);

            assert!(controller.current.is_none());
            assert!(controller.target.is_none());
        }
    }
}
