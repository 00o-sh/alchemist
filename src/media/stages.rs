//! The three queues a job goes through: getting ready (probing, planning, test
//! clips), encoding, and finishing (joining, checking, saving).
//!
//! `transcode.concurrent_jobs` counts encodes only. A job gives its encoder up
//! as soon as the last frame is encoded, so the next one starts while the first
//! is still being joined and checked. How far the other two may run ahead or
//! fall behind is capped, which also caps the temporary files on disk.

use crate::error::Result;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Jobs that may get ready, or wait for an encoder, at the same time.
const MAX_PREPARING: usize = 2;
/// Jobs that are joined, checked and saved at the same time.
const FINISHERS: usize = 2;
/// No new encode starts while this many are being finished or wait for it.
const MAX_FINISHING: usize = 4;
const POLL: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Preparing,
    Encoding,
    Finishing,
}

pub struct JobStages {
    encoders: Arc<Semaphore>,
    finishers: Arc<Semaphore>,
    paused: Arc<AtomicBool>,
    scheduler_paused: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    preparing: AtomicUsize,
    encoding: AtomicUsize,
    finishing: AtomicUsize,
}

/// How many jobs are at each stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct StageCounts {
    pub preparing: usize,
    pub encoding: usize,
    pub finishing: usize,
}

/// What a job that asked for an encoder should do next.
#[derive(Debug, PartialEq, Eq)]
pub enum EncoderTurn {
    Encode,
    /// It was cancelled while waiting.
    Stop,
    /// The engine is draining and starts nothing new.
    GiveBack,
}

impl JobStages {
    pub fn new(
        encoders: Arc<Semaphore>,
        paused: Arc<AtomicBool>,
        scheduler_paused: Arc<AtomicBool>,
        draining: Arc<AtomicBool>,
    ) -> Self {
        Self {
            encoders,
            finishers: Arc::new(Semaphore::new(FINISHERS)),
            paused,
            scheduler_paused,
            draining,
            preparing: AtomicUsize::new(0),
            encoding: AtomicUsize::new(0),
            finishing: AtomicUsize::new(0),
        }
    }

    pub fn counts(&self) -> StageCounts {
        StageCounts {
            preparing: self.preparing.load(Ordering::SeqCst),
            encoding: self.encoding.load(Ordering::SeqCst),
            finishing: self.finishing.load(Ordering::SeqCst),
        }
    }

    /// Whether another job may start getting ready. Never more than there are
    /// encoders, so that a changed priority still counts for the rest.
    pub fn can_prepare(&self, encoder_limit: usize) -> bool {
        self.preparing.load(Ordering::SeqCst) < encoder_limit.clamp(1, MAX_PREPARING)
    }

    fn count(&self, stage: Stage) -> &AtomicUsize {
        match stage {
            Stage::Preparing => &self.preparing,
            Stage::Encoding => &self.encoding,
            Stage::Finishing => &self.finishing,
        }
    }

    fn on_hold(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
            || self.scheduler_paused.load(Ordering::SeqCst)
            || self.finishing.load(Ordering::SeqCst) >= MAX_FINISHING
    }

    #[cfg(test)]
    pub(crate) fn finishers(&self) -> Arc<Semaphore> {
        self.finishers.clone()
    }
}

/// One job's place in the queues. Dropping it frees the place.
pub struct JobSlot {
    /// `None` runs the job without waiting for anything.
    stages: Option<Arc<JobStages>>,
    stage: Stage,
    encoder: Option<OwnedSemaphorePermit>,
    finisher: Option<OwnedSemaphorePermit>,
    encoded_at: Option<Instant>,
    /// The encode time, when it is not the time since this job started.
    encode_secs: Option<f64>,
}

impl JobSlot {
    pub fn unlimited() -> Self {
        Self {
            stages: None,
            stage: Stage::Preparing,
            encoder: None,
            finisher: None,
            encoded_at: None,
            encode_secs: None,
        }
    }

    pub fn prepare(stages: Arc<JobStages>) -> Self {
        stages.preparing.fetch_add(1, Ordering::SeqCst);
        let mut slot = Self::unlimited();
        slot.stages = Some(stages);
        slot
    }

    fn move_to(&mut self, stage: Stage) {
        if let Some(stages) = &self.stages {
            stages.count(stage).fetch_add(1, Ordering::SeqCst);
            stages.count(self.stage).fetch_sub(1, Ordering::SeqCst);
        }
        self.stage = stage;
    }

    /// Waits for a free encoder. `cancelled` is asked again and again.
    pub async fn wait_for_encoder<C, F>(&mut self, cancelled: C) -> Result<EncoderTurn>
    where
        C: Fn() -> F,
        F: Future<Output = Result<bool>>,
    {
        loop {
            if cancelled().await? {
                return Ok(EncoderTurn::Stop);
            }
            let Some(stages) = self.stages.clone() else {
                self.stage = Stage::Encoding;
                return Ok(EncoderTurn::Encode);
            };
            if self.stage == Stage::Encoding {
                return Ok(EncoderTurn::Encode);
            }
            if stages.draining.load(Ordering::SeqCst) {
                return Ok(EncoderTurn::GiveBack);
            }
            if !stages.on_hold()
                && let Ok(permit) = stages.encoders.clone().try_acquire_owned()
            {
                self.encoder = Some(permit);
                self.move_to(Stage::Encoding);
                return Ok(EncoderTurn::Encode);
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// The last frame is encoded: lets the next job have the encoder, then
    /// waits for a turn to finish this one.
    pub async fn wait_to_finish(&mut self) {
        if self.stage == Stage::Finishing {
            return;
        }
        self.encoded_at = Some(Instant::now());
        // Counted as finishing before the encoder is free, so that the next job
        // sees it.
        self.move_to(Stage::Finishing);
        self.encoder = None;
        if let Some(stages) = &self.stages {
            // Never closed, so this cannot fail.
            self.finisher = stages.finishers.clone().acquire_owned().await.ok();
        }
    }

    /// Sets the encode time of a job that began before a restart.
    pub fn set_encode_secs(&mut self, encode_secs: f64) {
        self.encode_secs = Some(encode_secs);
    }

    /// Seconds from `start` to the last encoded frame, or until now.
    pub fn encode_secs(&self, start: Instant) -> f64 {
        if let Some(encode_secs) = self.encode_secs {
            return encode_secs;
        }
        self.encoded_at
            .unwrap_or_else(Instant::now)
            .saturating_duration_since(start)
            .as_secs_f64()
    }
}

impl Drop for JobSlot {
    fn drop(&mut self) {
        if let Some(stages) = &self.stages {
            stages.count(self.stage).fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stages(encoders: usize) -> Arc<JobStages> {
        Arc::new(JobStages::new(
            Arc::new(Semaphore::new(encoders)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        ))
    }

    async fn not_cancelled() -> Result<bool> {
        Ok(false)
    }

    async fn turn(slot: &mut JobSlot) -> Option<EncoderTurn> {
        tokio::time::timeout(POLL * 3, slot.wait_for_encoder(not_cancelled))
            .await
            .ok()
            .and_then(Result::ok)
    }

    #[tokio::test]
    async fn the_encoder_is_free_while_a_job_waits_to_be_finished() {
        let stages = stages(1);
        // Nothing gets finished for now.
        let busy = stages.finishers().acquire_many_owned(2).await.ok();
        let mut first = JobSlot::prepare(stages.clone());
        let mut second = JobSlot::prepare(stages.clone());
        assert_eq!(turn(&mut first).await, Some(EncoderTurn::Encode));
        assert_eq!(turn(&mut second).await, None, "one encoder only");

        let finishing = tokio::spawn(async move {
            first.wait_to_finish().await;
            first
        });
        assert_eq!(turn(&mut second).await, Some(EncoderTurn::Encode));
        let counts = stages.counts();
        assert_eq!((counts.encoding, counts.finishing), (1, 1));
        assert!(!finishing.is_finished());

        drop(busy);
        assert!(finishing.await.is_ok());
        drop(second);
        let counts = stages.counts();
        assert_eq!(
            (counts.preparing, counts.encoding, counts.finishing),
            (0, 0, 0)
        );
    }

    #[tokio::test]
    async fn no_encode_starts_while_too_many_wait_to_be_finished() {
        let stages = stages(8);
        let mut finishing = Vec::new();
        for _ in 0..MAX_FINISHING {
            let mut slot = JobSlot::prepare(stages.clone());
            slot.move_to(Stage::Finishing);
            finishing.push(slot);
        }
        let mut next = JobSlot::prepare(stages.clone());
        assert_eq!(turn(&mut next).await, None);
        finishing.pop();
        assert_eq!(turn(&mut next).await, Some(EncoderTurn::Encode));
    }

    #[tokio::test]
    async fn a_ready_job_waits_out_a_pause_and_goes_back_on_a_drain() {
        let stages = stages(1);
        let mut slot = JobSlot::prepare(stages.clone());
        stages.paused.store(true, Ordering::SeqCst);
        assert_eq!(turn(&mut slot).await, None);
        stages.draining.store(true, Ordering::SeqCst);
        assert_eq!(turn(&mut slot).await, Some(EncoderTurn::GiveBack));
    }

    #[tokio::test]
    async fn a_job_cancelled_while_waiting_stops() {
        let stages = stages(0);
        let mut slot = JobSlot::prepare(stages);
        let stopped = slot.wait_for_encoder(|| async { Ok(true) }).await;
        assert_eq!(stopped.ok(), Some(EncoderTurn::Stop));
    }

    #[test]
    fn jobs_get_ready_only_a_little_ahead() {
        let stages = stages(4);
        assert!(stages.can_prepare(4));
        let first = JobSlot::prepare(stages.clone());
        assert!(stages.can_prepare(4));
        assert!(!stages.can_prepare(1), "one encoder, one job ahead");
        let _second = JobSlot::prepare(stages.clone());
        assert!(!stages.can_prepare(4));
        drop(first);
        assert!(stages.can_prepare(4));
    }
}
