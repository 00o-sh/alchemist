//! Carries Dolby Vision over into an AV1 encode.
//!
//! Dolby Vision is a picture any player can show plus, for every frame, a
//! small record (the RPU) that says how to show it better. Hardware encoders
//! write the picture only. Here the records are read from the original,
//! rewritten for a file without the extra picture layer of a disc, and put in
//! front of the frames of the finished AV1 file. The container then names it
//! Dolby Vision profile 10. A player without Dolby Vision ignores the records
//! and shows the plain HDR10 (or HLG) picture.
//!
//! FFmpeg reads the original and writes the result. In between passes a
//! Matroska stream, of which only the video track is changed.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};

use dolby_vision::rpu::ConversionMode;
use dolby_vision::rpu::dovi_rpu::DoviRpu;

use crate::error::{AlchemistError, Result};
use crate::media::pipeline::DolbyVision;

const EBML: u32 = 0x1A45_DFA3;
const SEGMENT: u32 = 0x1853_8067;
const SEEK_HEAD: u32 = 0x114D_9B74;
const CUES: u32 = 0x1C53_BB6B;
const VOID: u32 = 0xEC;
const CRC32: u32 = 0xBF;
const INFO: u32 = 0x1549_A966;
const TIMESTAMP_SCALE: u32 = 0x2A_D7B1;
const TRACKS: u32 = 0x1654_AE6B;
const TRACK_ENTRY: u32 = 0xAE;
const TRACK_NUMBER: u32 = 0xD7;
const CODEC_ID: u32 = 0x86;
const CLUSTER: u32 = 0x1F43_B675;
const CLUSTER_TIMESTAMP: u32 = 0xE7;
const SIMPLE_BLOCK: u32 = 0xA3;
const BLOCK_GROUP: u32 = 0xA0;
const BLOCK: u32 = 0xA1;
const BLOCK_ADDITION_MAPPING: u32 = 0x41E4;
const BLOCK_ADD_ID_NAME: u32 = 0x41A4;
const BLOCK_ADD_ID_TYPE: u32 = 0x41E7;
const BLOCK_ADD_ID_EXTRA_DATA: u32 = 0x41ED;

/// No element held in memory is larger: a frame, or a cluster of them.
const LARGEST_ELEMENT: u64 = 512 * 1024 * 1024;

/// How a film shows without Dolby Vision, if its records fit an AV1 file: 1
/// for HDR10, 4 for HLG.
pub fn kept_compatibility(dolby_vision: DolbyVision) -> Option<u8> {
    match (dolby_vision.profile?, dolby_vision.compatibility) {
        // Blu-ray. Its picture is HDR10, whatever the record calls it.
        (7, _) => Some(1),
        (8, Some(id @ (1 | 4))) => Some(id),
        _ => None,
    }
}

fn problem(message: impl std::fmt::Display) -> AlchemistError {
    AlchemistError::FFmpeg(format!("Dolby Vision could not be kept: {message}"))
}

struct Element {
    id: u32,
    /// `None`: until its parent ends, as in a stream.
    size: Option<u64>,
    header_len: u64,
}

fn read_element(reader: &mut impl Read) -> Result<Option<Element>> {
    let mut first = [0u8; 1];
    if reader.read(&mut first)? == 0 {
        return Ok(None);
    }
    let id_len = first[0].leading_zeros() as usize + 1;
    if id_len > 4 {
        return Err(problem("the Matroska data is damaged"));
    }
    let mut id = u32::from(first[0]);
    for _ in 1..id_len {
        id = id << 8 | u32::from(read_byte(reader)?);
    }
    let first = read_byte(reader)?;
    let size_len = first.leading_zeros() as usize + 1;
    if size_len > 8 {
        return Err(problem("the Matroska data is damaged"));
    }
    let mut size = u64::from(first) & ((1 << (8 - size_len)) - 1);
    for _ in 1..size_len {
        size = size << 8 | u64::from(read_byte(reader)?);
    }
    let unknown = (1u64 << (7 * size_len)) - 1;
    Ok(Some(Element {
        id,
        size: (size != unknown).then_some(size),
        header_len: (id_len + size_len) as u64,
    }))
}

fn read_byte(reader: &mut impl Read) -> Result<u8> {
    let mut byte = [0u8; 1];
    reader.read_exact(&mut byte)?;
    Ok(byte[0])
}

fn read_body(reader: &mut impl Read, element: &Element) -> Result<Vec<u8>> {
    let size = element
        .size
        .filter(|size| *size <= LARGEST_ELEMENT)
        .ok_or_else(|| problem("the Matroska data is damaged"))?;
    let mut body = Vec::new();
    reader.take(size).read_to_end(&mut body)?;
    if body.len() as u64 != size {
        return Err(problem("the Matroska data ends early"));
    }
    Ok(body)
}

fn unsigned(body: &[u8]) -> u64 {
    body.iter()
        .fold(0, |value, byte| value << 8 | u64::from(*byte))
}

/// The children of an element held in memory, each with its body.
fn children(body: &[u8]) -> Result<Vec<(u32, &[u8])>> {
    let mut found = Vec::new();
    let mut rest = body;
    while let Some(element) = read_element(&mut rest)? {
        let (child, after) = element
            .size
            .and_then(|size| usize::try_from(size).ok())
            .and_then(|size| rest.split_at_checked(size))
            .ok_or_else(|| problem("the Matroska data is damaged"))?;
        found.push((element.id, child));
        rest = after;
    }
    Ok(found)
}

fn put_element(out: &mut Vec<u8>, id: u32, body: &[u8]) {
    put_id(out, id);
    out.extend((body.len() as u64 | 1 << 56).to_be_bytes());
    out.extend(body);
}

fn put_id(out: &mut Vec<u8>, id: u32) {
    let skip = id.leading_zeros() as usize / 8;
    out.extend(&id.to_be_bytes()[skip..]);
}

/// A `Block` or `SimpleBlock`: track number, time within the cluster, flags,
/// then the frame.
struct BlockParts<'a> {
    track: u64,
    time: i16,
    head: &'a [u8],
    frame: &'a [u8],
}

fn block_parts(body: &[u8]) -> Result<BlockParts<'_>> {
    let damaged = || problem("the Matroska data is damaged");
    let first = *body.first().ok_or_else(damaged)?;
    let number_len = first.leading_zeros() as usize + 1;
    let head_len = number_len + 3;
    let (head, frame) = body.split_at_checked(head_len).ok_or_else(damaged)?;
    let marker = 1u64.checked_shl(7 * number_len as u32).unwrap_or(0);
    Ok(BlockParts {
        track: unsigned(&head[..number_len]) ^ marker,
        time: i16::from_be_bytes([head[number_len], head[number_len + 1]]),
        head,
        frame,
    })
}

/// The records of a film, ready for AV1, by the time of their frame in
/// nanoseconds.
#[derive(Default)]
struct Records {
    by_time: BTreeMap<i64, Vec<u8>>,
    unreadable: u64,
}

/// Collects the records from a Matroska stream of HEVC video. On a Blu-ray
/// they are on a second video track, so every track is looked at.
fn read_records(reader: &mut impl Read, mut on_bytes: impl FnMut(u64) -> bool) -> Result<Records> {
    let mut records = Records::default();
    let (mut scale, mut cluster_time) = (1_000_000i64, 0i64);
    let mut bytes = 0;
    while let Some(element) = read_element(reader)? {
        match element.id {
            SEGMENT | CLUSTER | BLOCK_GROUP | INFO => {}
            TIMESTAMP_SCALE => scale = unsigned(&read_body(reader, &element)?) as i64,
            CLUSTER_TIMESTAMP => cluster_time = unsigned(&read_body(reader, &element)?) as i64,
            SIMPLE_BLOCK | BLOCK => {
                let body = read_body(reader, &element)?;
                let block = block_parts(&body)?;
                if let Some(nal) = record_nal(block.frame) {
                    let time = (cluster_time + i64::from(block.time)) * scale;
                    match av1_record(nal) {
                        Ok(record) => {
                            records.by_time.insert(time, record);
                        }
                        Err(_) => records.unreadable += 1,
                    }
                }
                bytes += body.len() as u64;
                if !on_bytes(bytes) {
                    return Err(AlchemistError::Cancelled);
                }
            }
            _ => {
                let size = element
                    .size
                    .ok_or_else(|| problem("the Matroska data is damaged"))?;
                std::io::copy(&mut reader.take(size), &mut std::io::sink())?;
            }
        }
    }
    Ok(records)
}

/// The NAL unit with the Dolby Vision record (type 62) in a frame of HEVC.
fn record_nal(frame: &[u8]) -> Option<&[u8]> {
    let is_record = |nal: &&[u8]| nal.first().is_some_and(|byte| byte >> 1 & 0x3F == 62);
    if let Some(nals) = length_prefixed(frame) {
        return nals.into_iter().find(is_record);
    }
    // Start codes, as in a transport stream.
    let starts: Vec<usize> = frame
        .windows(3)
        .enumerate()
        .filter(|(_, window)| *window == [0, 0, 1])
        .map(|(at, _)| at + 3)
        .collect();
    starts
        .iter()
        .enumerate()
        .map(|(index, start)| {
            let end = starts
                .get(index + 1)
                .map_or(frame.len(), |next| next.saturating_sub(3));
            frame.get(*start..end).unwrap_or_default()
        })
        .find(is_record)
}

fn length_prefixed(frame: &[u8]) -> Option<Vec<&[u8]>> {
    let mut nals = Vec::new();
    let mut rest = frame;
    while !rest.is_empty() {
        let (length, after) = rest.split_first_chunk::<4>()?;
        let (nal, after) = after.split_at_checked(u32::from_be_bytes(*length) as usize)?;
        nals.push(nal);
        rest = after;
    }
    Some(nals)
}

/// A record as an AV1 metadata unit. One from a Blu-ray refers to the second
/// picture layer, which the encode does not have, so it is converted first.
fn av1_record(nal: &[u8]) -> Result<Vec<u8>> {
    let mut rpu = DoviRpu::parse_unspec62_nalu(nal).map_err(problem)?;
    if rpu.dovi_profile == 7 {
        rpu.convert_with_mode(ConversionMode::To81)
            .map_err(problem)?;
    }
    let message = rpu
        .write_av1_rpu_metadata_obu_t35_complete()
        .map_err(problem)?;
    // Kind of metadata: ITU-T T.35. A single set bit ends the unit.
    const ITU_T_T35: u8 = 4;
    const TRAILING_BITS: u8 = 0x80;
    let mut unit = vec![METADATA_UNIT << 3 | 0b10];
    let mut length = message.len() + 2;
    while length >= 0x80 {
        unit.push(length as u8 | 0x80);
        length >>= 7;
    }
    unit.push(length as u8);
    unit.push(ITU_T_T35);
    unit.extend(message);
    unit.push(TRAILING_BITS);
    Ok(unit)
}

const METADATA_UNIT: u8 = 5;

/// Where the picture data begins in a frame of AV1: the record goes in front
/// of it, after the sequence header and other metadata.
fn picture_start(frame: &[u8]) -> Result<usize> {
    const SEQUENCE_HEADER: u8 = 1;
    const TEMPORAL_DELIMITER: u8 = 2;
    const PADDING: u8 = 15;
    let damaged = || problem("the AV1 picture could not be read");
    let mut at = 0;
    loop {
        let header = *frame.get(at).ok_or_else(damaged)?;
        let unit = header >> 3 & 0xF;
        if ![SEQUENCE_HEADER, TEMPORAL_DELIMITER, METADATA_UNIT, PADDING].contains(&unit) {
            return Ok(at);
        }
        let mut next = at + 1 + usize::from(header >> 2 & 1);
        if header >> 1 & 1 == 0 {
            // No length: it is the last one.
            return Err(damaged());
        }
        let mut length = 0usize;
        for shift in 0..8 {
            let byte = *frame.get(next).ok_or_else(damaged)?;
            next += 1;
            length |= usize::from(byte & 0x7F) << (7 * shift);
            if byte & 0x80 == 0 {
                break;
            }
        }
        at = next.checked_add(length).ok_or_else(damaged)?;
    }
}

/// Puts the records into an AV1 file, frame by frame.
struct Embedder {
    records: Vec<(i64, Vec<u8>)>,
    /// Half a frame: how far a record may be from its frame.
    tolerance: i64,
    /// From the first record to the first frame.
    shift: Option<i64>,
    scale: i64,
    track: u64,
    frames: u64,
    missing: u64,
    next: usize,
    /// When the last frame shows, on the clock of the records.
    last: i64,
}

impl Embedder {
    fn record_at(&mut self, time: i64) -> Result<&[u8]> {
        let first = self
            .records
            .first()
            .ok_or_else(|| problem("the original has no Dolby Vision records"))?
            .0;
        let time = time - *self.shift.get_or_insert(time - first);
        while let (Some(current), Some(following)) =
            (self.records.get(self.next), self.records.get(self.next + 1))
        {
            if (following.0 - time).abs() > (current.0 - time).abs() {
                break;
            }
            self.next += 1;
        }
        let (at, record) = &self.records[self.next];
        self.frames += 1;
        self.last = time;
        if (at - time).abs() > self.tolerance {
            self.missing += 1;
        }
        Ok(record)
    }

    fn block(&mut self, body: &[u8], cluster_time: i64) -> Result<Option<Vec<u8>>> {
        let parts = block_parts(body)?;
        if parts.track != self.track {
            return Ok(None);
        }
        // Several frames in one block. FFmpeg never writes video like that.
        if parts.head.last().is_some_and(|flags| flags & 0b110 != 0) {
            return Err(problem("the video is laid out in an unknown way"));
        }
        let at = picture_start(parts.frame)?;
        let time = (cluster_time + i64::from(parts.time)) * self.scale;
        let record = self.record_at(time)?;
        let mut out = Vec::with_capacity(body.len() + record.len());
        out.extend(parts.head);
        out.extend(&parts.frame[..at]);
        out.extend(record);
        out.extend(&parts.frame[at..]);
        Ok(Some(out))
    }

    fn cluster(&mut self, body: &[u8]) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(body.len() + body.len() / 16);
        let mut time = 0;
        for (id, child) in children(body)? {
            match id {
                CLUSTER_TIMESTAMP => time = unsigned(child) as i64,
                CRC32 => continue,
                SIMPLE_BLOCK => {
                    if let Some(block) = self.block(child, time)? {
                        put_element(&mut out, id, &block);
                        continue;
                    }
                }
                BLOCK_GROUP => {
                    let mut group = Vec::with_capacity(child.len() + 1024);
                    for (id, part) in children(child)? {
                        match id {
                            CRC32 => {}
                            BLOCK => {
                                let block = self.block(part, time)?;
                                put_element(&mut group, id, block.as_deref().unwrap_or(part));
                            }
                            _ => put_element(&mut group, id, part),
                        }
                    }
                    put_element(&mut out, id, &group);
                    continue;
                }
                _ => {}
            }
            put_element(&mut out, id, child);
        }
        Ok(out)
    }
}

/// The tracks with the AV1 one marked as Dolby Vision, and its number.
fn mark_track(tracks: &[u8], config: &[u8; 24]) -> Result<(Vec<u8>, u64)> {
    let mut out = Vec::new();
    let mut number = None;
    for (id, body) in children(tracks)? {
        let parts = children(body).unwrap_or_default();
        let find = |wanted| parts.iter().find(|(id, _)| *id == wanted).map(|(_, b)| *b);
        if id == TRACK_ENTRY && number.is_none() && find(CODEC_ID) == Some(b"V_AV1") {
            number = find(TRACK_NUMBER).map(unsigned);
            let mut mapping = Vec::new();
            put_element(
                &mut mapping,
                BLOCK_ADD_ID_NAME,
                b"Dolby Vision configuration",
            );
            put_element(&mut mapping, BLOCK_ADD_ID_TYPE, b"dvvC");
            put_element(&mut mapping, BLOCK_ADD_ID_EXTRA_DATA, config);
            let mut entry = body.to_vec();
            put_element(&mut entry, BLOCK_ADDITION_MAPPING, &mapping);
            put_element(&mut out, id, &entry);
        } else if id != CRC32 {
            put_element(&mut out, id, body);
        }
    }
    let number = number.ok_or_else(|| problem("the encode has no AV1 picture"))?;
    Ok((out, number))
}

/// The Dolby Vision configuration of an AV1 file: profile 10, a picture with
/// records and no second layer.
fn configuration(compatibility: u8, width: u32, height: u32, fps: f64) -> [u8; 24] {
    // The highest number of pixels per second of each level, from level 1 on.
    const LEVELS: [f64; 13] = [
        22_118_400.0,
        27_648_000.0,
        49_766_400.0,
        62_208_000.0,
        124_416_000.0,
        199_065_600.0,
        248_832_000.0,
        398_131_200.0,
        497_664_000.0,
        995_328_000.0,
        995_328_000.0,
        1_990_656_000.0,
        3_981_312_000.0,
    ];
    let pixels = f64::from(width) * f64::from(height) * fps;
    let level = LEVELS
        .iter()
        .position(|most| pixels <= *most)
        .unwrap_or(LEVELS.len() - 1) as u8
        + 1;
    const PROFILE: u8 = 10;
    const RECORDS_AND_PICTURE: u8 = 0b101;
    let mut config = [0; 24];
    config[0] = 1;
    config[2] = PROFILE << 1 | level >> 5;
    config[3] = level << 3 | RECORDS_AND_PICTURE;
    config[4] = compatibility << 4;
    config
}

/// Writes `input` to `output` as a Matroska stream with the records in it.
/// Left out is what only holds for the file as it was: the index.
fn embed(
    input: &mut (impl Read + Seek),
    output: &mut impl Write,
    embedder: &mut Embedder,
    config: &[u8; 24],
    mut on_bytes: impl FnMut(u64) -> bool,
) -> Result<()> {
    let damaged = || problem("the encode is not a complete Matroska file");
    let header = read_element(input)?
        .filter(|element| element.id == EBML)
        .ok_or_else(damaged)?;
    let mut out = Vec::new();
    put_element(&mut out, EBML, &read_body(input, &header)?);
    let segment = read_element(input)?
        .filter(|element| element.id == SEGMENT)
        .ok_or_else(damaged)?;
    let mut at = input.stream_position()?;
    let end = match segment.size {
        Some(size) => at + size,
        None => input.seek(SeekFrom::End(0))?,
    };

    // FFmpeg reads the stream once, so everything else goes before the frames.
    let (mut others, mut clusters) = (Vec::new(), Vec::new());
    while at < end {
        input.seek(SeekFrom::Start(at))?;
        let element = read_element(input)?.ok_or_else(damaged)?;
        let size = element.size.ok_or_else(damaged)?;
        let start = at + element.header_len;
        at = start + size;
        match element.id {
            CLUSTER => clusters.push((start, element)),
            SEEK_HEAD | CUES | VOID | CRC32 => {}
            _ => others.push((start, element)),
        }
    }

    put_id(&mut out, SEGMENT);
    out.extend([0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);
    let mut marked = false;
    for (start, element) in &others {
        input.seek(SeekFrom::Start(*start))?;
        let body = read_body(input, element)?;
        match element.id {
            INFO => {
                if let Some((_, scale)) = children(&body)?
                    .into_iter()
                    .find(|(id, _)| *id == TIMESTAMP_SCALE)
                {
                    embedder.scale = unsigned(scale) as i64;
                }
                put_element(&mut out, INFO, &body);
            }
            TRACKS => {
                let (tracks, number) = mark_track(&body, config)?;
                embedder.track = number;
                marked = true;
                put_element(&mut out, TRACKS, &tracks);
            }
            id => put_element(&mut out, id, &body),
        }
    }
    if !marked {
        return Err(damaged());
    }
    output.write_all(&out)?;
    for (start, element) in &clusters {
        input.seek(SeekFrom::Start(*start))?;
        let cluster = embedder.cluster(&read_body(input, element)?)?;
        out.clear();
        put_element(&mut out, CLUSTER, &cluster);
        output.write_all(&out)?;
        if !on_bytes(*start) {
            return Err(AlchemistError::Cancelled);
        }
    }
    output.flush()?;
    Ok(())
}

/// An FFmpeg that does not outlive its use.
struct Running {
    child: Child,
    /// Read all the time: a full pipe would stop FFmpeg.
    log: Option<std::thread::JoinHandle<String>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Running {
    fn start(command: &mut Command) -> Result<Self> {
        let mut child = command
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|err| problem(format!("FFmpeg did not start: {err}")))?;
        let log = child.stderr.take().map(|stderr| {
            std::thread::spawn(move || {
                BufReader::new(stderr)
                    .split(b'\n')
                    .map_while(std::io::Result::ok)
                    .last()
                    .map(|line| String::from_utf8_lossy(&line).trim().to_string())
                    .unwrap_or_default()
            })
        });
        Ok(Self { child, log })
    }

    /// Waits for the end. Nothing else may hold its input or output open.
    fn finish(mut self) -> Result<()> {
        if self.child.wait()?.success() {
            return Ok(());
        }
        let last = self.log.take().and_then(|log| log.join().ok());
        Err(problem(format!(
            "FFmpeg failed: {}",
            last.unwrap_or_default()
        )))
    }
}

/// What the configuration of the result is made from.
pub struct Film {
    /// From [`kept_compatibility`].
    pub compatibility: u8,
    pub width: u32,
    pub height: u32,
    pub fps: f64,
}

/// Carries the Dolby Vision of `original` over into `encode`, an AV1 file made
/// from all of it, and writes the result to `output`. `encode` is not changed.
///
/// `on_progress` gets the work done and all of it, and says whether to go on.
/// Blocks until the end, which takes reading the whole original.
pub fn carry_over(
    original: &Path,
    film: &Film,
    encode: &Path,
    output: &Path,
    mut on_progress: impl FnMut(u64, u64) -> bool,
) -> Result<()> {
    let original_bytes = std::fs::metadata(original)?.len();
    let total = original_bytes + std::fs::metadata(encode)?.len();

    let mut reading = Running::start(
        Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-i"])
            .arg(original)
            .args(["-map", "0:V", "-c", "copy"])
            .args(["-f", "matroska", "pipe:1"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped()),
    )?;
    let stream = reading
        .child
        .stdout
        .take()
        .ok_or_else(|| problem("FFmpeg has no output"))?;
    let records = read_records(&mut BufReader::with_capacity(1 << 20, stream), |bytes| {
        on_progress(bytes.min(original_bytes), total)
    })?;
    reading.finish()?;

    let fps = if film.fps.is_finite() && film.fps > 0.0 {
        film.fps
    } else {
        24.0
    };
    let mut embedder = Embedder {
        records: records.by_time.into_iter().collect(),
        // The times in Matroska are rounded to a thousandth of a second.
        tolerance: (0.5e9 / fps) as i64 + 1_000_000,
        shift: None,
        scale: 1_000_000,
        track: 0,
        frames: 0,
        missing: 0,
        next: 0,
        last: 0,
    };
    let config = configuration(film.compatibility, film.width, film.height, fps);
    let mut writing = Running::start(
        Command::new("ffmpeg")
            .args(["-v", "error", "-y", "-i", "pipe:0"])
            .args(["-map", "0", "-c", "copy", "-map_metadata", "0"])
            .args(["-default_mode", "passthrough", "-f", "matroska"])
            .arg(output)
            .stdin(Stdio::piped())
            .stdout(Stdio::null()),
    )?;
    let sink = writing
        .child
        .stdin
        .take()
        .ok_or_else(|| problem("FFmpeg has no input"))?;
    let embedded = embed(
        &mut BufReader::with_capacity(1 << 20, std::fs::File::open(encode)?),
        &mut BufWriter::with_capacity(1 << 20, sink),
        &mut embedder,
        &config,
        |bytes| on_progress(original_bytes + bytes, total),
    );
    let finished = match embedded {
        // FFmpeg gave up first, so it knows why.
        Err(AlchemistError::Io(err)) if err.kind() == std::io::ErrorKind::BrokenPipe => {
            writing.finish().and(Err(problem(err)))
        }
        Err(err) => Err(err),
        Ok(()) => writing.finish(),
    };
    let Embedder {
        records: all,
        frames,
        missing,
        last,
        ..
    } = embedder;
    // Both start together by definition. If they do not end together, frames
    // went missing at one end and every record would sit on the wrong frame.
    let ends_apart = all.last().map_or(0, |(end, _)| {
        ((end - last).abs() as f64 * fps / 1e9).round() as u64
    });
    let result = finished.and_then(|()| {
        // A join can be a frame off. More than that is not the same film.
        if frames == 0 || missing > 2 && missing * 1_000 > frames {
            return Err(problem(format!(
                "{missing} of {frames} frames have no record in the original ({} unreadable)",
                records.unreadable
            )));
        }
        if ends_apart > 2 {
            return Err(problem(format!(
                "the encode and the original end {ends_apart} frames apart"
            )));
        }
        // The original may be deleted soon.
        std::fs::File::options()
            .write(true)
            .open(output)?
            .sync_all()?;
        Ok(())
    });
    if result.is_err() {
        let _ = std::fs::remove_file(output);
    }
    result
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use dolby_vision::rpu::extension_metadata::blocks::{
        ExtMetadataBlock, ExtMetadataBlockLevel1, ExtMetadataBlockLevel6,
    };
    use dolby_vision::rpu::generate::{GenerateConfig, VideoShot};

    const FRAMES: usize = 72;

    fn run(args: &[&str], path: &Path) -> anyhow::Result<()> {
        let status = Command::new("ffmpeg")
            .args(["-v", "error", "-y"])
            .args(args)
            .arg(path)
            .status()?;
        anyhow::ensure!(status.success(), "ffmpeg failed: {args:?}");
        Ok(())
    }

    /// One record per frame, each with a brightness of its own.
    fn numbered_records() -> anyhow::Result<Vec<Vec<u8>>> {
        let config = GenerateConfig {
            length: FRAMES,
            level6: Some(ExtMetadataBlockLevel6 {
                max_display_mastering_luminance: 1000,
                min_display_mastering_luminance: 1,
                max_content_light_level: 1000,
                max_frame_average_light_level: 400,
            }),
            shots: (0..FRAMES)
                .map(|index| VideoShot {
                    start: index,
                    duration: 1,
                    metadata_blocks: vec![ExtMetadataBlock::Level1(ExtMetadataBlockLevel1 {
                        min_pq: 0,
                        max_pq: 2100 + index as u16,
                        avg_pq: 1300,
                    })],
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let records = config.generate_rpu_list()?;
        anyhow::ensure!(records.len() == FRAMES);
        records
            .iter()
            .map(|record| record.write_hevc_unspec62_nalu())
            .collect()
    }

    fn brightness(record: &DoviRpu) -> Option<u16> {
        match record.vdr_dm_data.as_ref()?.get_block(1)? {
            ExtMetadataBlock::Level1(block) => Some(block.max_pq),
            _ => None,
        }
    }

    /// The frames of the first video track, each with its time.
    fn frames(path: &Path) -> anyhow::Result<Vec<(i64, Vec<u8>)>> {
        let mut reader = BufReader::new(std::fs::File::open(path)?);
        let (mut cluster, mut found) = (0, Vec::new());
        while let Some(element) = read_element(&mut reader)? {
            match element.id {
                SEGMENT | CLUSTER | BLOCK_GROUP => {}
                _ => {
                    let body = read_body(&mut reader, &element)?;
                    if element.id == CLUSTER_TIMESTAMP {
                        cluster = unsigned(&body) as i64;
                    } else if [SIMPLE_BLOCK, BLOCK].contains(&element.id) {
                        let block = block_parts(&body)?;
                        if block.track == 1 {
                            found.push((cluster + i64::from(block.time), block.frame.to_vec()));
                        }
                    }
                }
            }
        }
        Ok(found)
    }

    /// Gives every frame of an HEVC file its record, in the order of showing.
    fn add_records(from: &Path, to: &Path, records: &[Vec<u8>]) -> anyhow::Result<()> {
        let mut times: Vec<i64> = frames(from)?.iter().map(|(time, _)| *time).collect();
        times.sort_unstable();
        anyhow::ensure!(times.len() == records.len());
        let mut added = 0;
        let mut rest = &std::fs::read(from)?[..];
        let mut out = Vec::new();
        while let Some(element) = read_element(&mut rest)? {
            if element.id == SEGMENT {
                put_id(&mut out, SEGMENT);
                out.extend([0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);
                continue;
            }
            let body = read_body(&mut rest, &element)?;
            match element.id {
                SEEK_HEAD | CUES | VOID => {}
                CLUSTER => {
                    let (mut cluster, mut time) = (Vec::new(), 0);
                    for (id, child) in children(&body)? {
                        let mut child = child.to_vec();
                        if id == CLUSTER_TIMESTAMP {
                            time = unsigned(&child) as i64;
                        }
                        if id == SIMPLE_BLOCK && block_parts(&child)?.track == 1 {
                            let shown = time + i64::from(block_parts(&child)?.time);
                            let record = &records[times.binary_search(&shown).unwrap_or(0)];
                            child.extend((record.len() as u32).to_be_bytes());
                            child.extend(record);
                            added += 1;
                        }
                        put_element(&mut cluster, id, &child);
                    }
                    put_element(&mut out, CLUSTER, &cluster);
                }
                id => put_element(&mut out, id, &body),
            }
        }
        anyhow::ensure!(added == records.len(), "only {added} frames have a record");
        std::fs::write(to, out)?;
        Ok(())
    }

    const FILM: Film = Film {
        compatibility: 1,
        width: 320,
        height: 180,
        fps: 24_000.0 / 1_001.0,
    };

    pub(crate) struct Films {
        pub(crate) root: std::path::PathBuf,
        pub(crate) original: std::path::PathBuf,
        pub(crate) encode: std::path::PathBuf,
    }

    impl Drop for Films {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    /// A film with Dolby Vision, B-frames, sound and chapters, and its encode.
    /// `None` where FFmpeg cannot make them.
    pub(crate) fn films() -> anyhow::Result<Option<Films>> {
        let encoders = Command::new("ffmpeg")
            .args(["-hide_banner", "-encoders"])
            .output()
            .map(|output| String::from_utf8_lossy(&output.stdout).into_owned())
            .unwrap_or_default();
        if !encoders.contains("libx265") || !encoders.contains("libaom-av1") {
            return Ok(None);
        }
        let root = std::env::temp_dir().join(format!("alchemist_dv_{}", rand::random::<u64>()));
        std::fs::create_dir_all(&root)?;
        let films = Films {
            original: root.join("original.mkv"),
            encode: root.join("encode.mkv"),
            root,
        };
        let (plain, chapters) = (films.root.join("plain.mkv"), films.root.join("chapters"));
        std::fs::write(
            &chapters,
            ";FFMETADATA1\n[CHAPTER]\nTIMEBASE=1/1000\nSTART=0\nEND=1000\ntitle=One\n\
             [CHAPTER]\nTIMEBASE=1/1000\nSTART=1000\nEND=3000\ntitle=Two\n",
        )?;
        let chapters = chapters.to_string_lossy().into_owned();
        let picture = "testsrc2=s=320x180:r=24000/1001:d=4,format=yuv420p10le";
        let count = FRAMES.to_string();
        run(
            &[
                "-f",
                "lavfi",
                "-i",
                picture,
                "-f",
                "lavfi",
                "-i",
                "sine=440:r=48000:d=3",
                "-i",
                &chapters,
                "-map",
                "0",
                "-map",
                "1",
                "-map_chapters",
                "2",
                "-frames:v",
                &count,
                "-c:v",
                "libx265",
                "-preset",
                "ultrafast",
                "-x265-params",
                "log-level=error:bframes=3:keyint=24:colorprim=bt2020:transfer=smpte2084:colormatrix=bt2020nc",
                "-color_primaries",
                "bt2020",
                "-color_trc",
                "smpte2084",
                "-colorspace",
                "bt2020nc",
                "-c:a",
                "ac3",
                "-metadata:s:a:0",
                "language=eng",
            ],
            &plain,
        )?;
        add_records(&plain, &films.original, &numbered_records()?)?;
        let original = films.original.to_string_lossy().into_owned();
        run(
            &[
                "-i",
                &original,
                "-map",
                "0",
                "-c:v",
                "libaom-av1",
                "-cpu-used",
                "8",
                "-crf",
                "50",
                "-g",
                "24",
                "-c:a",
                "copy",
            ],
            &films.encode,
        )?;
        Ok(Some(films))
    }

    pub(crate) fn probe(path: &Path) -> anyhow::Result<serde_json::Value> {
        let output = Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-show_streams",
                "-show_chapters",
                "-of",
                "json",
            ])
            .arg(path)
            .output()?;
        Ok(serde_json::from_slice(&output.stdout)?)
    }

    #[test]
    fn every_frame_of_an_av1_encode_gets_its_own_record() -> anyhow::Result<()> {
        let Some(films) = films()? else {
            return Ok(());
        };
        let output = films.root.join("output.mkv");
        carry_over(&films.original, &FILM, &films.encode, &output, |_, _| true)?;

        let (before, after) = (frames(&films.encode)?, frames(&output)?);
        assert_eq!(after.len(), FRAMES);
        for (index, ((_, plain), (_, frame))) in before.iter().zip(&after).enumerate() {
            let at = picture_start(plain)?;
            assert_eq!(plain[..at], frame[..at], "frame {index}");
            assert_eq!(plain[at..], frame[frame.len() - (plain.len() - at)..]);
            let unit = &frame[at..frame.len() - (plain.len() - at)];
            assert_eq!(unit[0], 0x2A);
            let length_len = unit[1..].iter().take_while(|byte| **byte >= 0x80).count() + 1;
            let message = &unit[1 + length_len..];
            assert_eq!((message[0], message.last()), (4, Some(&0x80)));
            let record = DoviRpu::parse_itu_t35_dovi_metadata_obu(&message[1..message.len() - 1])?;
            assert_eq!(brightness(&record), Some(2100 + index as u16));
            assert_eq!(record.dovi_profile, 8);
        }

        let (before, after) = (probe(&films.encode)?, probe(&output)?);
        let config = &after["streams"][0]["side_data_list"]
            .as_array()
            .and_then(|list| list.iter().find(|data| data["dv_profile"].is_number()))
            .cloned()
            .unwrap_or_default();
        assert_eq!(config["dv_profile"], 10, "{after}");
        assert_eq!(config["dv_bl_signal_compatibility_id"], 1);
        assert_eq!(config["rpu_present_flag"], 1);
        assert_eq!(config["el_present_flag"], 0);
        for field in [
            "color_transfer",
            "color_primaries",
            "pix_fmt",
            "r_frame_rate",
        ] {
            assert_eq!(before["streams"][0][field], after["streams"][0][field]);
        }
        assert_eq!(after["streams"][1]["codec_name"], "ac3");
        assert_eq!(after["streams"][1]["tags"]["language"], "eng");
        assert_eq!(after["chapters"], before["chapters"]);
        assert_eq!(after["chapters"].as_array().map(Vec::len), Some(2));
        // It decodes, and seeking works: the index is back.
        run(
            &["-ss", "1.5", "-i", &output.to_string_lossy(), "-f", "null"],
            Path::new("-"),
        )
    }

    #[test]
    fn records_that_do_not_belong_to_the_encode_are_refused() -> anyhow::Result<()> {
        let Some(films) = films()? else {
            return Ok(());
        };
        let (cut, output) = (films.root.join("cut.mkv"), films.root.join("output.mkv"));
        let encode = films.encode.to_string_lossy().into_owned();
        run(
            &["-ss", "1.1", "-i", &encode, "-map", "0", "-c", "copy"],
            &cut,
        )?;
        let result = carry_over(&films.original, &FILM, &cut, &output, |_, _| true);
        let message = result.err().map(|err| err.to_string()).unwrap_or_default();
        assert!(message.contains("frames apart"), "{message}");
        assert!(!output.exists());

        // No records at all.
        let plain = films.root.join("plain.mkv");
        let result = carry_over(&plain, &FILM, &films.encode, &output, |_, _| true);
        let message = result.err().map(|err| err.to_string()).unwrap_or_default();
        assert!(message.contains("no Dolby Vision records"), "{message}");
        assert!(!output.exists());
        Ok(())
    }

    /// As on a Blu-ray: the picture is one track, the records are on another.
    #[test]
    fn records_on_a_second_video_track_are_found() -> anyhow::Result<()> {
        let Some(films) = films()? else {
            return Ok(());
        };
        let (disc, output) = (films.root.join("disc.mkv"), films.root.join("output.mkv"));
        let plain = films.root.join("plain.mkv").to_string_lossy().into_owned();
        let original = films.original.to_string_lossy().into_owned();
        run(
            &[
                "-i", &plain, "-i", &original, "-map", "0:v", "-map", "1:v", "-c", "copy",
            ],
            &disc,
        )?;
        carry_over(&disc, &FILM, &films.encode, &output, |_, _| true)?;
        assert_eq!(
            probe(&output)?["streams"][0]["side_data_list"][0]["dv_profile"],
            10
        );
        Ok(())
    }

    #[test]
    fn it_stops_when_told_to() -> anyhow::Result<()> {
        let Some(films) = films()? else {
            return Ok(());
        };
        let output = films.root.join("output.mkv");
        let result = carry_over(&films.original, &FILM, &films.encode, &output, |_, _| false);
        assert!(matches!(result, Err(AlchemistError::Cancelled)));
        assert!(!output.exists());
        Ok(())
    }

    #[test]
    fn a_blu_ray_record_no_longer_asks_for_the_second_layer() -> anyhow::Result<()> {
        let record = numbered_records()?.swap_remove(5);
        let mut blu_ray = DoviRpu::parse_unspec62_nalu(&record)?;
        blu_ray.convert_with_mode(ConversionMode::ToMel)?;
        assert_eq!(blu_ray.dovi_profile, 7);
        let unit = av1_record(&blu_ray.write_hevc_unspec62_nalu()?)?;
        let start = unit
            .windows(2)
            .position(|bytes| bytes == [4, 0xB5])
            .unwrap_or_default();
        let record = DoviRpu::parse_itu_t35_dovi_metadata_obu(&unit[start + 1..unit.len() - 1])?;
        assert_eq!(record.dovi_profile, 8);
        assert!(record.el_type.is_none());
        assert_eq!(brightness(&record), Some(2105));
        Ok(())
    }

    #[test]
    fn a_record_is_found_however_the_frame_is_laid_out() {
        let (picture, record) = ([0x02, 1, 7, 7], [0x7C, 1, 0x19, 8]);
        let mut prefixed = Vec::new();
        for nal in [&picture, &record] {
            prefixed.extend(4u32.to_be_bytes());
            prefixed.extend(nal);
        }
        assert_eq!(record_nal(&prefixed), Some(&record[..]));
        let codes = [&[0, 0, 0, 1][..], &picture, &[0, 0, 1], &record].concat();
        assert_eq!(record_nal(&codes), Some(&record[..]));
        assert_eq!(record_nal(&prefixed[..8]), None);
    }

    #[test]
    fn the_configuration_names_profile_10_and_the_level() {
        let config = configuration(1, 3840, 2160, 24_000.0 / 1_001.0);
        assert_eq!(config[..5], [1, 0, 10 << 1, 6 << 3 | 0b101, 1 << 4]);
        assert_eq!(configuration(4, 1920, 1080, 24.0)[3] >> 3, 3);
        assert_eq!(configuration(1, 3840, 2160, 60.0)[3] >> 3, 9);
    }

    #[test]
    fn only_films_with_a_usable_picture_fit_an_av1_file() {
        for (profile, compatibility, expected) in [
            (Some(7), Some(6), Some(1)),
            (Some(7), None, Some(1)),
            (Some(8), Some(1), Some(1)),
            (Some(8), Some(4), Some(4)),
            (Some(8), Some(2), None),
            (Some(8), None, None),
            (Some(5), Some(0), None),
            (None, None, None),
        ] {
            let dolby_vision = DolbyVision {
                profile,
                compatibility,
            };
            assert_eq!(kept_compatibility(dolby_vision), expected, "{profile:?}");
        }
    }

    #[test]
    fn damaged_data_is_an_error_and_not_a_crash() {
        assert!(read_element(&mut &[0u8, 1][..]).is_err());
        assert!(children(&[0xA3, 0x85, 1]).is_err());
        assert!(block_parts(&[]).is_err());
        assert!(block_parts(&[0, 1]).is_err());
        assert!(picture_start(&[]).is_err());
        assert!(picture_start(&[0x12, 0xFF, 0xFF]).is_err());
        assert!(picture_start(&[0x10]).is_err());
    }
}
