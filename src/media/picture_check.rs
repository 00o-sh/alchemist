//! Compares an encode with its source on a few short clips.
//!
//! Scoring a whole film with VMAF takes about as long as playing it, so the
//! check scores clips spread through it. Joined segments can sit a frame or
//! two off the source; comparing each frame with its neighbour scores a perfect
//! encode in the 20s. Each clip is therefore lined up first, by PSNR on a small
//! picture, and then scored.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncReadExt as _;
use tokio::process::Command;
use tokio::sync::OnceCell;

/// Names an FFmpeg to score with, when the one that encodes has no libvmaf.
const SCORING_FFMPEG_ENV: &str = "ALCHEMIST_VMAF_FFMPEG";
/// Long films get more: one in each separately encoded part.
const CLIPS: usize = 5;
const CLIP_SECS: f64 = 10.0;
/// A test clip is a little longer than what is scored, to line it up.
pub const TEST_CLIP_SECS: f64 = CLIP_SECS + 2.0;
/// How many frames either way a clip may sit off the source.
const MAX_SHIFT: usize = 3;
/// Clips keep this far from a join, where the shift can change midway.
const JOIN_MARGIN_SECS: f64 = 2.0;
/// How much earlier a transport stream is read. A jump into one can land
/// between two keyframes, and then the picture starts at the next one.
const TRANSPORT_STREAM_LEAD_SECS: f64 = 10.0;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(20 * 60);

/// VMAF of each clip, in film order. Never empty.
#[derive(Debug, Clone, PartialEq)]
pub struct PictureScore {
    clips: Vec<f64>,
}

impl PictureScore {
    pub fn average(&self) -> f64 {
        self.clips.iter().sum::<f64>() / self.clips.len() as f64
    }

    pub fn lowest(&self) -> f64 {
        self.clips.iter().copied().fold(f64::INFINITY, f64::min)
    }

    pub fn clip_count(&self) -> usize {
        self.clips.len()
    }
}

/// What to compare.
#[derive(Debug, Clone, Copy)]
pub struct PictureCheck<'a> {
    pub source: &'a Path,
    /// The analyzed stream the encode was made from.
    pub source_video_stream_index: Option<usize>,
    pub encoded: &'a Path,
    pub duration_secs: f64,
    pub fps: f64,
    /// Length of the separately encoded parts, joined afterwards.
    pub segment_secs: f64,
}

impl PictureCheck<'_> {
    /// Scores every clip, or says why it could not. A clip that cannot be
    /// scored fails the whole check: skipping it could hide the damaged one.
    /// `on_clip` gets the number of clips scored so far and of all clips.
    pub async fn run(&self, on_clip: impl Fn(u64, u64)) -> Result<PictureScore, String> {
        let ffmpeg = scoring_ffmpeg()
            .await
            .ok_or("no FFmpeg with the libvmaf filter was found")?;
        let clips = clip_starts(self.duration_secs, self.segment_secs);
        if clips.is_empty() {
            return Err("the length of the film is unknown or too short".to_string());
        }
        let total = clips.len() as u64;
        let mut scores = Vec::with_capacity(clips.len());
        for start in clips {
            on_clip(scores.len() as u64, total);
            let score = self
                .score_clip(ffmpeg, start, start)
                .await
                .map_err(|err| format!("the clip at {start:.0} s could not be scored: {err}"))?;
            scores.push(score);
        }
        Ok(PictureScore { clips: scores })
    }

    /// Where `run` takes its clips. Test clips from the same places predict it.
    pub fn starts(&self) -> Vec<f64> {
        clip_starts(self.duration_secs, self.segment_secs)
    }

    /// Scores `encoded` when it is a test clip: only the part of the source
    /// from `start` on, `TEST_CLIP_SECS` long.
    pub async fn score_test_clip(&self, start: f64) -> Result<f64, String> {
        let ffmpeg = scoring_ffmpeg()
            .await
            .ok_or("no FFmpeg with the libvmaf filter was found")?;
        self.score_clip(ffmpeg, start, 0.0).await
    }

    async fn score_clip(
        &self,
        ffmpeg: &str,
        start: f64,
        encoded_start: f64,
    ) -> Result<f64, String> {
        let starts = [encoded_start, start];
        let shift = self.find_shift(ffmpeg, starts).await?;
        let frames = self.clip_frames();
        let threads = std::thread::available_parallelism().map_or(4, usize::from);
        let graph = format!(
            "[0:v:0]{},format=yuv420p[encoded];[1:{}]{}{},format=yuv420p[source];\
             [encoded][source]libvmaf=n_threads={threads}",
            pick_frames(MAX_SHIFT, frames),
            self.source_stream(),
            self.skip_lead(start),
            pick_frames(shift, frames),
        );
        let log = self
            .compare(ffmpeg, starts, &graph, &["-f", "null", "-"])
            .await?;
        parse_vmaf(&log).ok_or_else(|| "FFmpeg reported no VMAF score".to_string())
    }

    /// The first source frame that lines up with the encode's `MAX_SHIFT`th.
    async fn find_shift(&self, ffmpeg: &str, starts: [f64; 2]) -> Result<usize, String> {
        let frames = self.clip_frames();
        let candidates = 2 * MAX_SHIFT + 1;
        let labels = |name: char| {
            (0..candidates)
                .map(|index| format!("[{name}{index}]"))
                .collect::<String>()
        };
        let small = "scale=480:270:flags=fast_bilinear,format=gray";
        let mut graph = format!(
            "[0:v:0]{},{small},split={candidates}{};[1:{}]{}{small},split={candidates}{}",
            pick_frames(MAX_SHIFT, frames),
            labels('e'),
            self.source_stream(),
            self.skip_lead(starts[1]),
            labels('s'),
        );
        let mut outputs = Vec::new();
        for index in 0..candidates {
            graph.push_str(&format!(
                ";[s{index}]{}[t{index}];[e{index}][t{index}]psnr@shift{index}[o{index}]",
                pick_frames(index, frames)
            ));
            outputs.extend(["-map".to_string(), format!("[o{index}]")]);
            outputs.extend(["-f", "null", "-"].map(str::to_string));
        }
        let outputs: Vec<&str> = outputs.iter().map(String::as_str).collect();
        let log = self.compare(ffmpeg, starts, &graph, &outputs).await?;
        best_shift(&log, candidates).ok_or_else(|| "the clip could not be lined up".to_string())
    }

    async fn compare(
        &self,
        ffmpeg: &str,
        // In the encode and in the source.
        starts: [f64; 2],
        graph: &str,
        outputs: &[&str],
    ) -> Result<String, String> {
        let mut command = Command::new(ffmpeg);
        command.args(["-hide_banner", "-nostdin", "-nostats"]);
        let leads = [0.0, self.lead_secs(starts[1])];
        for ((input, start), lead) in [self.encoded, self.source]
            .into_iter()
            .zip(starts)
            .zip(leads)
        {
            let start = format!("{:.3}", start - lead);
            // A second more than needed covers the shifted frames.
            let length = format!("{:.3}", lead + CLIP_SECS + 1.0);
            command
                .args(["-ss", &start, "-t", &length, "-an", "-sn", "-dn", "-i"])
                .arg(input);
        }
        command
            .args(["-filter_complex", graph])
            .args(outputs)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let output = tokio::time::timeout(COMMAND_TIMEOUT, command.output())
            .await
            .map_err(|_| "FFmpeg took too long".to_string())?
            .map_err(|err| format!("FFmpeg did not start: {err}"))?;
        let log = String::from_utf8_lossy(&output.stderr).into_owned();
        if output.status.success() {
            Ok(log)
        } else {
            let last = log.lines().last().unwrap_or_default().trim();
            Err(format!("FFmpeg failed: {last}"))
        }
    }

    /// Seconds read from the source before a clip that starts at `start`.
    fn lead_secs(&self, start: f64) -> f64 {
        if super::scanner::is_transport_stream(self.source) {
            TRANSPORT_STREAM_LEAD_SECS.min(start)
        } else {
            0.0
        }
    }

    /// The filter that drops what was read before the clip, if anything was.
    fn skip_lead(&self, start: f64) -> String {
        match self.lead_secs(start) {
            lead if lead > 0.0 => format!("trim=start={lead:.3},"),
            _ => String::new(),
        }
    }

    fn source_stream(&self) -> String {
        super::ffmpeg::source_video_stream_spec(self.source_video_stream_index)
    }

    fn clip_frames(&self) -> usize {
        let fps = if self.fps.is_finite() && self.fps > 0.0 {
            self.fps
        } else {
            24.0
        };
        let secs = CLIP_SECS.min(self.duration_secs / 2.0);
        ((secs * fps) as usize).max(1)
    }
}

/// Filter chain keeping `count` frames from `first` on, numbered afresh so that
/// both sides pair up by position and not by rounded timestamps. The time base
/// is the same for both too: numbers that are rounded to the one of an MP4 on
/// one side and of a Matroska file on the other pair up the wrong frames.
fn pick_frames(first: usize, count: usize) -> String {
    format!(
        "trim=start_frame={first}:end_frame={},settb=1/24,setpts=N",
        first + count
    )
}

/// Where the clips start: spread evenly, each clear of the joins. A film of
/// more than `CLIPS` separately encoded parts gets a clip in every part that
/// is long enough to hold one, as each part can go wrong on its own.
fn clip_starts(duration_secs: f64, segment_secs: f64) -> Vec<f64> {
    if !duration_secs.is_finite() || duration_secs < 2.0 {
        return Vec::new();
    }
    // One clip per half minute, so that a short video is not scored twice over.
    let count = ((duration_secs / 30.0) as usize).clamp(1, CLIPS);
    let clip = CLIP_SECS.min(duration_secs / 2.0);
    let shortest_part = clip + 1.0 + 2.0 * JOIN_MARGIN_SECS;
    let parts = (duration_secs / segment_secs).ceil() as usize;
    // More parts than that come from a wrong duration.
    if segment_secs >= 2.0 * shortest_part && (CLIPS + 1..=1_000).contains(&parts) {
        return (0..parts)
            .map(|part| part as f64 * segment_secs)
            .map(|start| (start, segment_secs.min(duration_secs - start)))
            .filter(|(_, length)| *length >= shortest_part)
            .map(|(start, length)| start + (length - clip - 1.0) / 2.0)
            .collect();
    }
    (0..count)
        .map(|index| {
            let middle = duration_secs * (2 * index + 1) as f64 / (2 * count) as f64;
            let start = middle - clip / 2.0;
            if segment_secs < 2.0 * (clip + 2.0 * JOIN_MARGIN_SECS) {
                return start;
            }
            let segment = (middle / segment_secs).floor() * segment_secs;
            let earliest = segment + JOIN_MARGIN_SECS;
            let latest = segment + segment_secs - clip - 1.0 - JOIN_MARGIN_SECS;
            start.clamp(earliest, latest)
        })
        .map(|start| start.clamp(0.0, (duration_secs - clip - 1.0).max(0.0)))
        .collect()
}

/// The PSNR filter instance (`psnr@shiftN`) with the highest average.
fn best_shift(log: &str, candidates: usize) -> Option<usize> {
    let mut best: Option<(usize, f64)> = None;
    for index in 0..candidates {
        let instance = format!("psnr@shift{index} ");
        let average = log
            .lines()
            .find(|line| line.contains(&instance) && line.contains("average:"))?
            .split("average:")
            .nth(1)?
            .split_whitespace()
            .next()?
            .parse::<f64>()
            .ok()?;
        if best.is_none_or(|(_, highest)| average > highest) {
            best = Some((index, average));
        }
    }
    best.map(|(index, _)| index)
}

fn parse_vmaf(log: &str) -> Option<f64> {
    log.lines()
        .rev()
        .find_map(|line| line.split("VMAF score:").nth(1))?
        .trim()
        .parse()
        .ok()
}

/// Whether an FFmpeg that can compute VMAF is installed.
pub async fn can_score() -> bool {
    scoring_ffmpeg().await.is_some()
}

/// The first FFmpeg that can compute VMAF. Many builds, jellyfin-ffmpeg among
/// them, cannot.
async fn scoring_ffmpeg() -> Option<&'static str> {
    static FOUND: OnceCell<Option<String>> = OnceCell::const_new();
    FOUND
        .get_or_init(|| async {
            let configured = std::env::var(SCORING_FFMPEG_ENV).ok();
            let candidates = configured
                .into_iter()
                .chain(["ffmpeg-vmaf".to_string(), "ffmpeg".to_string()]);
            for candidate in candidates {
                let filters = Command::new(&candidate)
                    .args(["-hide_banner", "-filters"])
                    .stdin(Stdio::null())
                    .output()
                    .await;
                if filters.is_ok_and(|output| {
                    String::from_utf8_lossy(&output.stdout).contains(" libvmaf ")
                }) {
                    return Some(candidate);
                }
            }
            None
        })
        .await
        .as_deref()
}

/// How much sooner than the film, or than the source's sound, the sound may end.
const AUDIO_END_GAP_SECS: f64 = 30.0;

/// Decodes every audio track of `path` and says what went wrong, if anything.
/// The stream counts and the length can be right in a file whose sound does
/// not decode. Sound that ends well before the film is only a problem when the
/// sound of `source` goes on for longer.
/// `on_secs` gets the seconds decoded so far.
pub async fn audio_problem(
    path: &Path,
    source: &Path,
    duration_secs: f64,
    on_secs: impl Fn(f64),
) -> Option<String> {
    let output = match decode_audio(path, on_secs).await {
        Ok(output) => output,
        Err(problem) => return Some(problem),
    };
    let log = String::from_utf8_lossy(&output.stderr);
    // FFmpeg skips what it cannot read or decode and still exits with success.
    const SIGNS: [&str; 5] = [
        "Error while decoding",
        "Error submitting packet",
        "Invalid data found",
        "exceeds containing master element",
        "File ended prematurely",
    ];
    let decode_error = log
        .lines()
        .find(|line| SIGNS.iter().any(|sign| line.contains(sign)));
    if let Some(line) = decode_error {
        return Some(format!("its audio does not decode: {}", line.trim()));
    }
    if !output.status.success() {
        let line = log.lines().next().unwrap_or("unknown error").trim();
        return Some(format!("its audio does not decode: {line}"));
    }
    let decoded_secs = decoded_seconds(&String::from_utf8_lossy(&output.stdout)).unwrap_or(0.0);
    let gap_secs = AUDIO_END_GAP_SECS.min(duration_secs / 4.0);
    if decoded_secs + gap_secs >= duration_secs {
        return None;
    }
    let source_secs = decode_audio(source, |_| ())
        .await
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| decoded_seconds(&String::from_utf8_lossy(&output.stdout)));
    if source_secs.is_some_and(|source_secs| decoded_secs + gap_secs >= source_secs) {
        return None;
    }
    Some(format!(
        "its audio ends at {decoded_secs:.0} s of {duration_secs:.0} s"
    ))
}

async fn decode_audio(
    path: &Path,
    on_secs: impl Fn(f64),
) -> std::result::Result<std::process::Output, String> {
    let mut command = Command::new("ffmpeg");
    command
        .args(["-hide_banner", "-nostdin", "-nostats", "-v", "error"])
        .args(["-progress", "pipe:1", "-i"])
        .arg(path)
        .args(["-map", "0:a?", "-vn", "-sn", "-dn", "-f", "null", "-"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    match tokio::time::timeout(COMMAND_TIMEOUT, output_with_progress(command, on_secs)).await {
        Err(_) => Err("checking its audio took too long".to_string()),
        Ok(Err(err)) => Err(format!("its audio could not be checked: {err}")),
        Ok(Ok(output)) => Ok(output),
    }
}

/// Like `Command::output`, passing on how far FFmpeg says it has got.
async fn output_with_progress(
    mut command: Command,
    on_secs: impl Fn(f64),
) -> std::io::Result<std::process::Output> {
    let mut child = command.spawn()?;
    let mut stdout = child.stdout.take().ok_or(std::io::ErrorKind::BrokenPipe)?;
    let mut stderr = child.stderr.take().ok_or(std::io::ErrorKind::BrokenPipe)?;
    let mut report = Vec::new();
    let mut errors = Vec::new();
    let read_report = async {
        while stdout.read_buf(&mut report).await? > 0 {
            let latest = &report[report.len().saturating_sub(1024)..];
            if let Some(secs) = decoded_seconds(&String::from_utf8_lossy(latest)) {
                on_secs(secs);
            }
        }
        Ok(())
    };
    let (_, _, status) =
        tokio::try_join!(read_report, stderr.read_to_end(&mut errors), child.wait())?;
    Ok(std::process::Output {
        status,
        stdout: report,
        stderr: errors,
    })
}

/// The last `out_time_us` of FFmpeg's progress report. `None` when it never
/// reported a time, as for a file without audio.
fn decoded_seconds(progress: &str) -> Option<f64> {
    progress
        .lines()
        .rev()
        .find_map(|line| {
            line.strip_prefix("out_time_us=")?
                .trim()
                .parse::<f64>()
                .ok()
        })
        .map(|micros| micros / 1_000_000.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clips_are_spread_out_and_clear_of_the_joins() {
        let starts = clip_starts(2900.0, 600.0);
        assert_eq!(starts.len(), 5);
        for start in &starts {
            let into_segment = start % 600.0;
            assert!(into_segment >= 2.0, "{start}");
            assert!(into_segment + CLIP_SECS + 1.0 <= 598.0, "{start}");
        }
        assert!(starts.windows(2).all(|pair| pair[1] - pair[0] > 500.0));
        assert!(starts[0] < 350.0 && starts[4] > 2500.0, "{starts:?}");
    }

    #[test]
    fn every_separately_encoded_part_of_a_long_film_gets_a_clip() {
        // The last part of 100 s counts too; one of 10 s cannot hold a clip.
        for (duration, clips) in [(7300.0, 13), (7210.0, 12), (7200.0, 12), (3001.0, 5)] {
            let starts = clip_starts(duration, 600.0);
            let parts: Vec<usize> = starts
                .iter()
                .map(|start| (start / 600.0) as usize)
                .collect();
            assert_eq!(parts, (0..clips).collect::<Vec<_>>(), "{duration}");
            for (part, start) in starts.iter().enumerate() {
                let begin = part as f64 * 600.0;
                let end = (begin + 600.0).min(duration);
                assert!(*start >= begin + JOIN_MARGIN_SECS, "{duration}: {start}");
                assert!(start + CLIP_SECS + 1.0 + JOIN_MARGIN_SECS <= end, "{start}");
            }
        }
    }

    #[test]
    fn clips_stay_inside_short_videos() {
        for duration in [2.0, 9.0, 31.0, 75.0, 603.0] {
            let clip = CLIP_SECS.min(duration / 2.0);
            for start in clip_starts(duration, 600.0) {
                assert!(
                    start >= 0.0 && start + clip <= duration,
                    "{duration}: {start}"
                );
            }
        }
        assert!(clip_starts(0.0, 600.0).is_empty());
        assert!(clip_starts(f64::NAN, 600.0).is_empty());
    }

    #[test]
    fn the_shift_with_the_highest_psnr_wins() {
        let log = "[psnr@shift0 @ 0x1] PSNR y:21.0 average:21.0 min:1 max:2\n\
                   [psnr@shift1 @ 0x2] PSNR y:inf average:inf min:inf max:inf\n\
                   [psnr@shift2 @ 0x3] PSNR y:22.5 average:22.5 min:1 max:2\n";
        assert_eq!(best_shift(log, 3), Some(1));
        // A comparison that did not run is no answer.
        assert_eq!(best_shift(log, 4), None);
    }

    #[test]
    fn a_missing_score_is_not_a_score() {
        assert_eq!(
            parse_vmaf("frame=1\n[Parsed_libvmaf_6 @ 0x1] VMAF score: 97.25\n"),
            Some(97.25)
        );
        assert_eq!(parse_vmaf("no such filter: 'libvmaf'"), None);
    }

    fn run_ffmpeg(args: &[&str], output: &Path) -> anyhow::Result<()> {
        let status = std::process::Command::new("ffmpeg")
            .args(["-v", "error", "-y"])
            .args(args)
            .arg(output)
            .status()?;
        anyhow::ensure!(status.success(), "ffmpeg failed for {}", output.display());
        Ok(())
    }

    fn check<'a>(source: &'a Path, encoded: &'a Path) -> PictureCheck<'a> {
        PictureCheck {
            source,
            source_video_stream_index: Some(0),
            encoded,
            duration_secs: 40.0,
            fps: 24.0,
            segment_secs: 600.0,
        }
    }

    const SCENE: &str = "testsrc2=size=640x360:rate=24:duration=40";

    #[tokio::test]
    async fn a_clip_two_frames_off_is_lined_up() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("alchemist_shift_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir)?;
        let source = dir.join("source.mkv");
        let late = dir.join("late.mkv");
        run_ffmpeg(
            &["-f", "lavfi", "-i", SCENE, "-c:v", "libx264", "-crf", "12"],
            &source,
        )?;
        let source_arg = source.to_string_lossy().into_owned();
        run_ffmpeg(
            &[
                "-i",
                &source_arg,
                "-vf",
                "trim=start_frame=2,setpts=N/24/TB",
                "-c:v",
                "libx264",
            ],
            &late,
        )?;
        let same = check(&source, &source)
            .find_shift("ffmpeg", [10.0; 2])
            .await;
        let shifted = check(&source, &late).find_shift("ffmpeg", [10.0; 2]).await;
        std::fs::remove_dir_all(&dir)?;
        assert_eq!(same, Ok(MAX_SHIFT));
        assert_eq!(shifted, Ok(MAX_SHIFT + 2));
        Ok(())
    }

    #[tokio::test]
    async fn scores_tell_a_good_encode_from_a_bad_one() -> anyhow::Result<()> {
        if scoring_ffmpeg().await.is_none() {
            eprintln!("skipped: no FFmpeg with libvmaf ({SCORING_FFMPEG_ENV} can name one)");
            return Ok(());
        }
        let dir = std::env::temp_dir().join(format!("alchemist_vmaf_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir)?;
        let (source, good, bad) = (dir.join("s.mkv"), dir.join("g.mkv"), dir.join("b.mkv"));
        run_ffmpeg(
            &["-f", "lavfi", "-i", SCENE, "-c:v", "libx264", "-crf", "12"],
            &source,
        )?;
        let source_arg = source.to_string_lossy().into_owned();
        let shift = "trim=start_frame=1,setpts=N/24/TB";
        run_ffmpeg(
            &[
                "-i",
                &source_arg,
                "-vf",
                shift,
                "-c:v",
                "libx264",
                "-crf",
                "16",
            ],
            &good,
        )?;
        run_ffmpeg(&["-i", &source_arg, "-c:v", "libx264", "-crf", "50"], &bad)?;
        let good = check(&source, &good).run(|_, _| ()).await;
        let bad = check(&source, &bad).run(|_, _| ()).await;
        let missing = check(&source, &dir.join("none.mkv")).run(|_, _| ()).await;
        std::fs::remove_dir_all(&dir)?;
        let good = good.map_err(anyhow::Error::msg)?;
        assert!(good.lowest() > 95.0, "{good:?}");
        assert!(bad.map_err(anyhow::Error::msg)?.average() < 70.0);
        assert!(missing.is_err());
        Ok(())
    }

    /// MP4 and Matroska round the times of their frames differently.
    #[tokio::test]
    async fn an_mp4_source_is_compared_frame_by_frame() -> anyhow::Result<()> {
        if scoring_ffmpeg().await.is_none() {
            eprintln!("skipped: no FFmpeg with libvmaf ({SCORING_FFMPEG_ENV} can name one)");
            return Ok(());
        }
        let dir = std::env::temp_dir().join(format!("alchemist_mp4_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir)?;
        let (source, copy) = (dir.join("source.mp4"), dir.join("copy.mkv"));
        run_ffmpeg(
            &["-f", "lavfi", "-i", SCENE, "-c:v", "libx264", "-crf", "12"],
            &source,
        )?;
        run_ffmpeg(&["-i", &source.to_string_lossy(), "-c", "copy"], &copy)?;
        let scores = check(&source, &copy).run(|_, _| ()).await;
        std::fs::remove_dir_all(&dir)?;
        let scores = scores.map_err(anyhow::Error::msg)?;
        assert!(scores.lowest() > 95.0, "{scores:?}");
        Ok(())
    }

    /// A transport stream has no index: a jump into it lands between two
    /// keyframes, and the picture starts only at the next one.
    #[tokio::test]
    async fn a_transport_stream_source_is_lined_up() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("alchemist_ts_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir)?;
        let (source, copy) = (dir.join("source.m2ts"), dir.join("copy.mkv"));
        let offset = "4200";
        run_ffmpeg(
            &[
                "-f",
                "lavfi",
                "-i",
                SCENE,
                "-c:v",
                "libx264",
                "-g",
                "48",
                "-crf",
                "12",
                "-output_ts_offset",
                offset,
                "-mpegts_m2ts_mode",
                "1",
                "-f",
                "mpegts",
            ],
            &source,
        )?;
        run_ffmpeg(&["-i", &source.to_string_lossy(), "-c", "copy"], &copy)?;
        let mut shifts = Vec::new();
        for start in [5.0, 10.5, 21.3] {
            shifts.push(check(&source, &copy).find_shift("ffmpeg", [start; 2]).await);
        }
        let scores = match scoring_ffmpeg().await {
            Some(_) => Some(check(&source, &copy).run(|_, _| ()).await),
            None => None,
        };
        std::fs::remove_dir_all(&dir)?;
        for shift in shifts {
            let shift = shift.map_err(anyhow::Error::msg)?;
            assert!(shift.abs_diff(MAX_SHIFT) <= 1, "{shift}");
        }
        if let Some(scores) = scores {
            assert!(scores.map_err(anyhow::Error::msg)?.lowest() > 95.0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn broken_audio_is_noticed() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("alchemist_audio_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir)?;
        let good = dir.join("good.mkv");
        let args = ["-f", "lavfi", "-i", "sine=duration=20", "-c:a", "flac"];
        run_ffmpeg(&args, &good)?;
        let mut bytes = std::fs::read(&good)?;
        let middle = bytes.len() / 2;
        bytes[middle..middle + 4000].fill(0x5a);
        let broken = dir.join("broken.mkv");
        std::fs::write(&broken, bytes)?;
        let (good, broken) = (
            audio_problem(&good, &good, 20.0, |_| ()).await,
            audio_problem(&broken, &good, 20.0, |_| ()).await,
        );
        std::fs::remove_dir_all(&dir)?;
        assert_eq!(good, None);
        assert!(broken.is_some());
        Ok(())
    }

    /// Some films have a stretch without sound at the end, as after the credits.
    #[tokio::test]
    async fn sound_may_end_early_only_when_the_source_does_too() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("alchemist_audio_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir)?;
        let (short, full) = (dir.join("short.mkv"), dir.join("full.mkv"));
        for (seconds, path) in [(60, &short), (100, &full)] {
            let source = format!("sine=duration={seconds}");
            run_ffmpeg(&["-f", "lavfi", "-i", &source, "-c:a", "flac"], path)?;
        }
        let same = audio_problem(&short, &short, 100.0, |_| ()).await;
        let lost = audio_problem(&short, &full, 100.0, |_| ()).await;
        std::fs::remove_dir_all(&dir)?;
        assert_eq!(same, None);
        assert!(lost.is_some_and(|problem| problem.contains("ends at 60 s")));
        Ok(())
    }

    #[test]
    fn a_wrong_duration_does_not_plan_endless_clips() {
        assert!(clip_starts(1e9, 600.0).len() <= CLIPS);
        assert_eq!(clip_starts(36_000.0, 600.0).len(), 60);
    }
}
