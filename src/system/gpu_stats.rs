//! GPU usage from the kernel's per-client DRM statistics.
//!
//! Intel and AMD drivers publish, for every open `/dev/dri` file, how long
//! each engine worked for it and how much memory it holds
//! (`/proc/<pid>/fdinfo/<fd>`). Reading it needs no tools and no privileges
//! beyond seeing the process, so it works in a container for the FFmpeg
//! processes Alchemist starts. Processes outside the container are not seen.
//!
//! Format: <https://docs.kernel.org/gpu/drm-usage-stats.html>

use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct GpuUsage {
    /// Busiest engine group, 0-100.
    pub utilization: Option<f32>,
    pub memory_used_mb: Option<u64>,
    /// Share of the card's memory, where its size is known.
    pub memory_percent: Option<f32>,
}

/// One open DRM file, as its fdinfo describes it.
#[derive(Debug, Clone, Default, PartialEq)]
struct Client {
    device: String,
    id: u64,
    engines: HashMap<String, Engine>,
    vram_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct Engine {
    busy_ns: u64,
    cycles: u64,
    total_cycles: u64,
    /// Identical engines in the group; 0 when not reported, meaning one.
    capacity: u64,
}

fn parse_fdinfo(text: &str) -> Option<Client> {
    let mut client = Client::default();
    let mut has_id = false;
    // amdgpu prints both spellings of the same figure.
    let mut resident = 0u64;
    let mut memory = 0u64;
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        let Some(key) = key.trim().strip_prefix("drm-") else {
            continue;
        };
        if key == "pdev" {
            client.device = value.to_string();
        } else if key == "client-id" {
            client.id = value.parse().ok()?;
            has_id = true;
        } else if let Some(name) = key.strip_prefix("engine-capacity-") {
            client.engine(name).capacity = leading_number(value);
        } else if let Some(name) = key.strip_prefix("engine-") {
            client.engine(name).busy_ns = leading_number(value);
        } else if let Some(name) = key.strip_prefix("total-cycles-") {
            client.engine(name).total_cycles = leading_number(value);
        } else if let Some(name) = key.strip_prefix("cycles-") {
            client.engine(name).cycles = leading_number(value);
        } else if let Some(region) = key.strip_prefix("resident-") {
            if is_vram(region) {
                resident += bytes(value);
            }
        } else if let Some(region) = key.strip_prefix("memory-")
            && is_vram(region)
        {
            memory += bytes(value);
        }
    }
    client.vram_bytes = resident.max(memory);
    has_id.then_some(client)
}

/// `local0` on i915, `vram0` on xe, `vram` on amdgpu.
fn is_vram(region: &str) -> bool {
    region.starts_with("local") || region.starts_with("vram")
}

fn leading_number(value: &str) -> u64 {
    value
        .split_whitespace()
        .next()
        .and_then(|number| number.parse().ok())
        .unwrap_or(0)
}

fn bytes(value: &str) -> u64 {
    let unit = match value.split_whitespace().nth(1) {
        Some("KiB") => 1024,
        Some("MiB") => 1024 * 1024,
        _ => 1,
    };
    leading_number(value).saturating_mul(unit)
}

impl Client {
    fn engine(&mut self, name: &str) -> &mut Engine {
        self.engines.entry(name.to_string()).or_default()
    }
}

/// Every DRM client visible under `proc_root`, once each: duplicated file
/// descriptors describe the same client.
fn read_clients(proc_root: &Path) -> HashMap<(String, u64), Client> {
    let mut clients = HashMap::new();
    let Ok(processes) = std::fs::read_dir(proc_root) else {
        return clients;
    };
    for process in processes.flatten() {
        if !process
            .file_name()
            .to_string_lossy()
            .bytes()
            .all(|byte| byte.is_ascii_digit())
        {
            continue;
        }
        let Ok(files) = std::fs::read_dir(process.path().join("fd")) else {
            continue;
        };
        for file in files.flatten() {
            let is_drm =
                std::fs::read_link(file.path()).is_ok_and(|target| target.starts_with("/dev/dri"));
            if !is_drm {
                continue;
            }
            let info = process.path().join("fdinfo").join(file.file_name());
            if let Some(client) = std::fs::read_to_string(info)
                .ok()
                .and_then(|text| parse_fdinfo(&text))
            {
                clients.insert((client.device.clone(), client.id), client);
            }
        }
    }
    clients
}

/// Usage of the busiest device between two readings.
fn usage_between(
    before: &HashMap<(String, u64), Client>,
    now: &HashMap<(String, u64), Client>,
    elapsed_ns: u64,
    vram_total: impl Fn(&str) -> Option<u64>,
) -> GpuUsage {
    let mut busy: HashMap<(&str, &str), f64> = HashMap::new();
    let mut memory: HashMap<&str, u64> = HashMap::new();
    for (key, client) in now {
        *memory.entry(&client.device).or_default() += client.vram_bytes;
        // Without an earlier reading, its counters cover an unknown time.
        let Some(earlier) = before.get(key) else {
            continue;
        };
        for (name, engine) in &client.engines {
            let was = earlier.engines.get(name).copied().unwrap_or_default();
            let (work, time) = if engine.total_cycles > was.total_cycles {
                (
                    engine.cycles.saturating_sub(was.cycles),
                    engine.total_cycles - was.total_cycles,
                )
            } else {
                (engine.busy_ns.saturating_sub(was.busy_ns), elapsed_ns)
            };
            if time > 0 {
                *busy.entry((&client.device, name)).or_default() +=
                    work as f64 / time as f64 / engine.capacity.max(1) as f64;
            }
        }
    }

    let (device, utilization) = busy.iter().fold(
        (None, 0.0f64),
        |(device, highest), (&(candidate, _), &share)| {
            if device.is_none() || share > highest {
                (Some(candidate), share)
            } else {
                (device, highest)
            }
        },
    );
    let device = device.or_else(|| {
        memory
            .iter()
            .max_by_key(|(_, used)| **used)
            .map(|(device, _)| *device)
    });
    let used = device.and_then(|device| memory.get(device)).copied();
    let total = device.and_then(vram_total).filter(|total| *total > 0);
    GpuUsage {
        utilization: Some((utilization * 100.0).clamp(0.0, 100.0) as f32),
        memory_used_mb: Some(used.unwrap_or(0) / 1024 / 1024),
        memory_percent: total
            .map(|total| (used.unwrap_or(0) as f64 / total as f64 * 100.0).min(100.0) as f32),
    }
}

/// Whether a GPU here is run by a driver that publishes these statistics.
fn has_supported_gpu(drm_class: &Path) -> bool {
    std::fs::read_dir(drm_class).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            entry.file_name().to_string_lossy().starts_with("renderD")
                && std::fs::read_link(entry.path().join("device/driver")).is_ok_and(|driver| {
                    driver
                        .file_name()
                        .is_some_and(|name| name == "i915" || name == "xe" || name == "amdgpu")
                })
        })
    })
}

/// Turns the kernel's running totals into current usage. Keeps the last
/// reading, so each call covers the time since the one before.
#[derive(Default)]
pub struct GpuSampler {
    last: Option<(Instant, HashMap<(String, u64), Client>)>,
}

impl GpuSampler {
    /// `None` when no GPU here publishes these statistics.
    pub fn sample(&mut self) -> Option<GpuUsage> {
        if !has_supported_gpu(Path::new("/sys/class/drm")) {
            return None;
        }
        let now = Instant::now();
        let clients = read_clients(Path::new("/proc"));
        let mut usage = match &self.last {
            Some((then, before)) => usage_between(
                before,
                &clients,
                u64::try_from(now.duration_since(*then).as_nanos()).unwrap_or(u64::MAX),
                vram_total_bytes,
            ),
            None => usage_between(&HashMap::new(), &clients, 0, vram_total_bytes),
        };
        // Work is under way but there is nothing yet to measure it against.
        if self.last.is_none() && !clients.is_empty() {
            usage.utilization = None;
        }
        self.last = Some((now, clients));
        Some(usage)
    }
}

/// amdgpu publishes the card's memory size; the Intel drivers do not.
fn vram_total_bytes(device: &str) -> Option<u64> {
    std::fs::read_to_string(
        Path::new("/sys/bus/pci/devices")
            .join(device)
            .join("mem_info_vram_total"),
    )
    .ok()?
    .trim()
    .parse()
    .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// From an Arc A380 encoding AV1 (Linux 6.18, i915).
    const ARC: &str = "pos:\t0\nflags:\t02100002\ndrm-driver:\ti915\ndrm-client-id:\t3737
drm-pdev:\t0000:44:00.0\ndrm-total-system0:\t125460 KiB\ndrm-resident-system0:\t125456 KiB
drm-total-local0:\t984572 KiB\ndrm-shared-local0:\t0\ndrm-active-local0:\t352512 KiB
drm-resident-local0:\t943036 KiB\ndrm-purgeable-local0:\t128 KiB
drm-resident-stolen-local0:\t0\ndrm-engine-render:\t0 ns
drm-engine-video:\t82357418572 ns\ndrm-engine-capacity-video:\t2
drm-engine-video-enhance:\t0 ns\ndrm-engine-capacity-video-enhance:\t2\n";

    fn reading(texts: &[&str]) -> HashMap<(String, u64), Client> {
        texts
            .iter()
            .filter_map(|text| parse_fdinfo(text))
            .map(|client| ((client.device.clone(), client.id), client))
            .collect()
    }

    #[test]
    fn arc_utilization_counts_both_video_engines_across_encodes() {
        let other = ARC.replace("3737", "3741").replace("943036", "0");
        let later = ARC.replace("82357418572", "83357418572");
        let other_later = other.replace("82357418572", "82857418572");
        // 1.0 s and 0.5 s of work in 1 s, on two engines.
        let usage = usage_between(
            &reading(&[ARC, &other]),
            &reading(&[&later, &other_later]),
            1_000_000_000,
            |_| None,
        );
        assert_eq!(usage.utilization, Some(75.0));
        assert_eq!(usage.memory_used_mb, Some(920));
        assert_eq!(usage.memory_percent, None);
    }

    #[test]
    fn xe_utilization_comes_from_gpu_cycles() {
        let before = "drm-pdev: a\ndrm-client-id: 1\ndrm-resident-vram0: 512 MiB
drm-cycles-vcs: 100\ndrm-total-cycles-vcs: 1000\ndrm-engine-capacity-vcs: 1";
        let after = before
            .replace("vcs: 1000", "vcs: 3000")
            .replace("cycles-vcs: 100\n", "cycles-vcs: 600\n");
        let usage = usage_between(&reading(&[before]), &reading(&[&after]), 1, |_| {
            Some(2 * 1024 * 1024 * 1024)
        });
        assert_eq!(usage.utilization, Some(25.0));
        assert_eq!(usage.memory_used_mb, Some(512));
        assert_eq!(usage.memory_percent, Some(25.0));
    }

    #[test]
    fn idle_gpu_reads_zero() {
        let usage = usage_between(&HashMap::new(), &HashMap::new(), 1, |_| None);
        assert_eq!(usage.utilization, Some(0.0));
        assert_eq!(usage.memory_used_mb, Some(0));
    }

    #[test]
    fn a_new_encode_does_not_count_its_past_as_current_work() {
        let usage = usage_between(&HashMap::new(), &reading(&[ARC]), 1_000_000, |_| None);
        assert_eq!(usage.utilization, Some(0.0));
        assert_eq!(usage.memory_used_mb, Some(920));
    }

    #[test]
    fn files_that_are_not_drm_clients_are_ignored() {
        assert_eq!(
            parse_fdinfo("pos:\t0\nflags:\t0100000\nmnt_id:\t28\n"),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    fn clients_are_found_through_their_file_descriptors_once() -> anyhow::Result<()> {
        let root = std::env::temp_dir().join(format!("alchemist_fdinfo_{}", rand::random::<u64>()));
        let process = root.join("42");
        std::fs::create_dir_all(process.join("fd"))?;
        std::fs::create_dir_all(process.join("fdinfo"))?;
        for fd in ["5", "6"] {
            std::os::unix::fs::symlink("/dev/dri/renderD128", process.join("fd").join(fd))?;
            std::fs::write(process.join("fdinfo").join(fd), ARC)?;
        }
        let clients = read_clients(&root);
        std::fs::remove_dir_all(&root)?;
        assert_eq!(clients.len(), 1);
        Ok(())
    }
}
