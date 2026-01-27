use smol::channel::{Receiver, Sender};
use smol::Timer;

use crate::channel_ext::ReceiverExt;

use super::Brightness;
use std::time::Duration;

// const MIN_TRANSITION_DURATION_MS: u64 = 400;
// const MAX_TRANSITION_DURATION_MS: u64 = 3000;
// const TRANSITION_STEP_INTERVAL_MS: u64 = 33; // 33ms ~= 30fps, 16ms ~= 60fps, 7ms ~= 144fps
const WAITING_SLEEP_MS: u64 = 100;

pub struct Controller {
    brightness: Brightness,
    user_tx: Sender<u64>,
    prediction_rx: Receiver<u64>,
    current: Option<u64>,
    target: Option<Target>,
    min_transition_duration_ms: u64,
    max_transition_duration_ms: u64,
    transition_step_interval_ms: u64,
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
    pub fn new(
        brightness: Brightness,
        user_tx: Sender<u64>,
        prediction_rx: Receiver<u64>,
        min_transition_duration_ms: u64,
        max_transition_duration_ms: u64,
        transition_step_interval_ms: u64,
    ) -> Self {
        Self {
            brightness,
            user_tx,
            prediction_rx,
            current: None,
            target: None,
            min_transition_duration_ms,
            max_transition_duration_ms,
            transition_step_interval_ms,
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
                let range = self.brightness.range();
                let total_range = (range.max - range.min).max(1);

                // Scale duration proportionally to the change magnitude:
                // transition_duration = (change_amount / total_range) * MAX_DURATION
                let transition_duration_ms = ((diff as u128
                    * self.max_transition_duration_ms as u128)
                    / total_range as u128) as u64;
                let transition_duration_ms = transition_duration_ms.clamp(
                    self.min_transition_duration_ms,
                    self.max_transition_duration_ms,
                );

                let max_steps = (transition_duration_ms / self.transition_step_interval_ms).max(1);
                let num_steps = diff.min(max_steps).max(1);
                let step_size = diff.div_ceil(num_steps);
                let step_delay_ms =
                    (transition_duration_ms / num_steps).max(self.transition_step_interval_ms);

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
    use smol::channel::bounded;

    fn create_controller(brightness: Brightness) -> (Controller, Receiver<u64>, Sender<u64>) {
        let (user_tx, user_rx) = bounded(10);
        let (prediction_tx, prediction_rx) = bounded(10);
        let controller = Controller::new(brightness, user_tx, prediction_rx, 400, 3000, 33);
        (controller, user_rx, prediction_tx)
    }

    mod target_reached {
        use super::*;

        #[test]
        fn positive_step_at_exact_target() {
            let target = Target {
                desired: 100,
                step: 5,
                step_delay_ms: 16,
            };
            assert!(target.reached(100));
        }

        #[test]
        fn positive_step_overshot() {
            let target = Target {
                desired: 100,
                step: 5,
                step_delay_ms: 16,
            };
            assert!(target.reached(105));
        }

        #[test]
        fn positive_step_below_target() {
            let target = Target {
                desired: 100,
                step: 5,
                step_delay_ms: 16,
            };
            assert!(!target.reached(95));
        }

        #[test]
        fn negative_step_at_exact_target() {
            let target = Target {
                desired: 50,
                step: -5,
                step_delay_ms: 16,
            };
            assert!(target.reached(50));
        }

        #[test]
        fn negative_step_overshot() {
            let target = Target {
                desired: 50,
                step: -5,
                step_delay_ms: 16,
            };
            assert!(target.reached(45));
        }

        #[test]
        fn negative_step_above_target() {
            let target = Target {
                desired: 50,
                step: -5,
                step_delay_ms: 16,
            };
            assert!(!target.reached(55));
        }
    }

    mod update_target {
        use super::*;

        #[test]
        fn unchanged_when_target_already_matches_desired() {
            let brightness = Brightness::Mock {
                get: vec![],
                set: vec![],
            };
            let (mut ctrl, _, _) = create_controller(brightness);
            ctrl.current = Some(50);
            let existing = Target {
                desired: 80,
                step: 1,
                step_delay_ms: 16,
            };
            ctrl.target = Some(existing);

            ctrl.update_target(80);

            assert_eq!(ctrl.target, Some(existing));
        }

        #[test]
        fn no_target_when_desired_equals_current() {
            let brightness = Brightness::Mock {
                get: vec![],
                set: vec![],
            };
            let (mut ctrl, _, _) = create_controller(brightness);
            ctrl.current = Some(50);

            ctrl.update_target(50);

            assert!(ctrl.target.is_none());
        }

        #[test]
        fn positive_step_when_increasing() {
            let brightness = Brightness::Mock {
                get: vec![],
                set: vec![],
            };
            let (mut ctrl, _, _) = create_controller(brightness);
            ctrl.current = Some(30);

            ctrl.update_target(70);

            let target = ctrl.target.unwrap();
            assert_eq!(target.desired, 70);
            assert!(target.step > 0);
        }

        #[test]
        fn negative_step_when_decreasing() {
            let brightness = Brightness::Mock {
                get: vec![],
                set: vec![],
            };
            let (mut ctrl, _, _) = create_controller(brightness);
            ctrl.current = Some(70);

            ctrl.update_target(30);

            let target = ctrl.target.unwrap();
            assert_eq!(target.desired, 30);
            assert!(target.step < 0);
        }

        #[test]
        fn step_delay_respects_minimum_interval() {
            let brightness = Brightness::Mock {
                get: vec![],
                set: vec![],
            };
            let (mut ctrl, _, _) = create_controller(brightness);
            ctrl.current = Some(50);

            ctrl.update_target(51);

            assert!(ctrl.target.unwrap().step_delay_ms >= 33);
        }

        #[test]
        fn replaces_old_target_with_new_desired() {
            let brightness = Brightness::Mock {
                get: vec![],
                set: vec![],
            };
            let (mut ctrl, _, _) = create_controller(brightness);
            ctrl.current = Some(50);
            ctrl.target = Some(Target {
                desired: 60,
                step: 1,
                step_delay_ms: 16,
            });

            ctrl.update_target(90);

            assert_eq!(ctrl.target.unwrap().desired, 90);
        }
    }

    mod update_current {
        use super::*;

        #[test]
        fn sets_current_and_notifies_user() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![],
                    set: vec![],
                };
                let (mut ctrl, user_rx, _) = create_controller(brightness);

                ctrl.update_current(75).await;

                assert_eq!(ctrl.current, Some(75));
                assert_eq!(user_rx.recv().await.unwrap(), 75);
            });
        }

        #[test]
        fn clears_existing_target() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![],
                    set: vec![],
                };
                let (mut ctrl, _user_rx, _prediction_tx) = create_controller(brightness);
                ctrl.target = Some(Target {
                    desired: 100,
                    step: 5,
                    step_delay_ms: 16,
                });

                ctrl.update_current(75).await;

                assert!(ctrl.target.is_none());
            });
        }
    }

    mod transition {
        use super::*;

        #[test]
        fn clears_target_when_reached() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![],
                    set: vec![],
                };
                let (mut ctrl, _, _) = create_controller(brightness);
                ctrl.current = Some(100);
                ctrl.target = Some(Target {
                    desired: 100,
                    step: 5,
                    step_delay_ms: 16,
                });

                ctrl.transition().await;

                assert!(ctrl.target.is_none());
            });
        }

        #[test]
        fn advances_current_by_positive_step() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![],
                    set: vec![55],
                };
                let (mut ctrl, _, _) = create_controller(brightness);
                ctrl.current = Some(50);
                ctrl.target = Some(Target {
                    desired: 100,
                    step: 5,
                    step_delay_ms: 16,
                });

                ctrl.transition().await;

                assert_eq!(ctrl.current, Some(55));
            });
        }

        #[test]
        fn advances_current_by_negative_step() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![],
                    set: vec![45],
                };
                let (mut ctrl, _, _) = create_controller(brightness);
                ctrl.current = Some(50);
                ctrl.target = Some(Target {
                    desired: 10,
                    step: -5,
                    step_delay_ms: 16,
                });

                ctrl.transition().await;

                assert_eq!(ctrl.current, Some(45));
            });
        }

        #[test]
        fn preserves_target_until_reached() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![],
                    set: vec![55],
                };
                let (mut ctrl, _, _) = create_controller(brightness);
                ctrl.current = Some(50);
                ctrl.target = Some(Target {
                    desired: 100,
                    step: 5,
                    step_delay_ms: 16,
                });

                ctrl.transition().await;

                assert!(ctrl.target.is_some());
            });
        }
    }

    mod step_integration {
        use super::*;

        #[test]
        fn external_brightness_change_notifies_user_and_clears_target() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![80],
                    set: vec![],
                };
                let (mut ctrl, user_rx, prediction_tx) = create_controller(brightness);
                ctrl.current = Some(50);
                ctrl.target = Some(Target {
                    desired: 70,
                    step: 1,
                    step_delay_ms: 16,
                });
                prediction_tx.send(70).await.unwrap();

                ctrl.step().await;

                assert_eq!(ctrl.current, Some(80));
                assert_eq!(user_rx.recv().await.unwrap(), 80);
                assert!(ctrl.target.is_none());
            });
        }

        #[test]
        fn initializes_current_on_first_step() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![50],
                    set: vec![],
                };
                let (mut ctrl, user_rx, prediction_tx) = create_controller(brightness);
                assert!(ctrl.current.is_none());
                prediction_tx.send(50).await.unwrap();

                ctrl.step().await;

                assert_eq!(ctrl.current, Some(50));
                assert_eq!(user_rx.recv().await.unwrap(), 50);
            });
        }

        #[test]
        fn no_target_when_prediction_matches_current() {
            smol::block_on(async {
                let brightness = Brightness::Mock {
                    get: vec![50],
                    set: vec![],
                };
                let (mut ctrl, _, prediction_tx) = create_controller(brightness);
                ctrl.current = Some(50);
                prediction_tx.send(50).await.unwrap();

                ctrl.step().await;

                assert!(ctrl.target.is_none());
            });
        }
    }
}
