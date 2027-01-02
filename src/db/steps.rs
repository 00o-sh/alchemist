//! What a job is doing right now, in more detail than its state: a finished
//! encode is still joined, copied, compared and saved. Kept in memory only.

use super::events::JobEvent;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::broadcast::Sender;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepName {
    TestingQuality,
    WaitingForEncoder,
    WaitingForSpace,
    WaitingToFinish,
    Joining,
    Copying,
    KeepingDolbyVision,
    CheckingPicture,
    Saving,
    CheckingSound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobStep {
    pub name: StepName,
    /// How far along the step is, when that is known.
    pub percent: Option<u8>,
    /// Seconds the rest of the step takes at the speed so far.
    pub eta_secs: Option<u64>,
}

#[derive(Debug)]
struct Running {
    step: JobStep,
    since: Instant,
}

/// The current step of every job that has one.
#[derive(Debug, Clone, Default)]
pub struct JobSteps(Arc<Mutex<HashMap<i64, Running>>>);

impl JobSteps {
    fn lock(&self) -> MutexGuard<'_, HashMap<i64, Running>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn get(&self, job_id: i64) -> Option<JobStep> {
        self.lock().get(&job_id).map(|running| running.step)
    }

    /// The step to announce, unless its name and percentage are still the same.
    fn set(&self, job_id: i64, name: StepName, done: Option<(u64, u64)>) -> Option<JobStep> {
        let mut steps = self.lock();
        let before = steps
            .get(&job_id)
            .filter(|running| running.step.name == name);
        let since = before.map_or_else(Instant::now, |running| running.since);
        let percent = done.map(|(done, total)| {
            let percent = done.min(total).saturating_mul(100).checked_div(total);
            u8::try_from(percent.unwrap_or(100)).unwrap_or(100)
        });
        if before.is_some_and(|running| running.step.percent == percent) {
            return None;
        }
        let step = JobStep {
            name,
            percent,
            eta_secs: done.and_then(|(done, total)| secs_left(since.elapsed(), done, total)),
        };
        steps.insert(job_id, Running { step, since });
        Some(step)
    }

    fn clear(&self, job_id: i64) -> bool {
        self.lock().remove(&job_id).is_some()
    }
}

/// `None` until something is done to go by.
fn secs_left(elapsed: Duration, done: u64, total: u64) -> Option<u64> {
    let left = total.checked_sub(done)?;
    (done > 0).then(|| (elapsed.as_secs_f64() * left as f64 / done as f64).round() as u64)
}

/// Records the steps of one job and announces them. The last step ends when
/// the reporter is dropped.
pub struct StepReporter {
    steps: JobSteps,
    events: Sender<JobEvent>,
    job_id: i64,
}

impl StepReporter {
    pub fn new(steps: JobSteps, events: Sender<JobEvent>, job_id: i64) -> Self {
        Self {
            steps,
            events,
            job_id,
        }
    }

    pub fn start(&self, name: StepName) {
        self.set(name, None);
    }

    pub fn progress(&self, name: StepName, done: u64, total: u64) {
        self.set(name, Some((done, total)));
    }

    fn set(&self, name: StepName, done: Option<(u64, u64)>) {
        if let Some(step) = self.steps.set(self.job_id, name, done) {
            self.announce(Some(step));
        }
    }

    fn announce(&self, step: Option<JobStep>) {
        let _ = self.events.send(JobEvent::Step {
            job_id: self.job_id,
            step,
        });
    }
}

impl Drop for StepReporter {
    fn drop(&mut self) {
        if self.steps.clear(self.job_id) {
            self.announce(None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_is_announced_once_and_ends_with_its_reporter() {
        let steps = JobSteps::default();
        let (events, mut received) = tokio::sync::broadcast::channel(16);
        let reporter = StepReporter::new(steps.clone(), events, 7);
        reporter.start(StepName::Joining);
        reporter.progress(StepName::Copying, 400, 1000);
        // Still 40 %.
        reporter.progress(StepName::Copying, 409, 1000);
        let copying = steps.get(7);
        assert!(
            copying.is_some_and(|step| step.name == StepName::Copying && step.percent == Some(40)),
            "{copying:?}"
        );
        assert_eq!(steps.get(8), None);
        drop(reporter);
        assert_eq!(steps.get(7), None);

        let mut seen = Vec::new();
        while let Ok(JobEvent::Step { job_id: 7, step }) = received.try_recv() {
            seen.push(step.map(|step| (step.name, step.percent)));
        }
        let joining = Some((StepName::Joining, None));
        assert_eq!(seen, [joining, Some((StepName::Copying, Some(40))), None]);
    }

    #[test]
    fn the_time_left_follows_from_the_speed_so_far() {
        let elapsed = Duration::from_secs(30);
        assert_eq!(secs_left(elapsed, 25, 100), Some(90));
        assert_eq!(secs_left(elapsed, 100, 100), Some(0));
        assert_eq!(secs_left(elapsed, 0, 100), None);
        assert_eq!(secs_left(elapsed, 101, 100), None);
    }

    #[test]
    fn an_empty_file_is_copied_completely() {
        let steps = JobSteps::default();
        let step = steps.set(1, StepName::Copying, Some((0, 0)));
        assert_eq!(step.and_then(|step| step.percent), Some(100));
    }
}
