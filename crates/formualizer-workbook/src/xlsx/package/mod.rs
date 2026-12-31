//! Bounded package admission and relationship-aware workbook discovery.
//! Verified source members remain authoritative and unchanged during discovery.
mod consumption;
#[cfg(test)]
mod consumption_tests;
mod content_types;
pub(super) use crate::xlsx::metadata::read_source as read_workbook;
use crate::xlsx::options::{ReadOptions, ReadPolicy};
pub(crate) use consumption::{ConsumptionBudget, read_selected};
mod ownership;
mod rewrite;
use crate::xlsx::recalculate::{IoError, XlsxRecalculateOptions, checkpoint, unsupported, xml};
pub(super) use content_types::{add_override, remove_overrides};
pub(super) use rewrite::{Edits, rewrite};
use std::collections::{BTreeMap, HashSet};
use std::io::{Cursor, Read, Seek};
use std::sync::Arc;
use zip::ZipArchive;

/// The package bytes an [`Archive`] reads: borrowed from the caller for one
/// call, or shared so the admitted source can outlive it. Either way they are
/// never copied and never written; a clone is another handle on the same
/// bytes.
#[derive(Clone)]
pub(crate) enum SourceBytes<'a> {
    Borrowed(&'a [u8]),
    Shared(Arc<[u8]>),
}
impl AsRef<[u8]> for SourceBytes<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Shared(bytes) => bytes,
        }
    }
}
impl std::ops::Deref for SourceBytes<'_> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.as_ref()
    }
}
impl<'a> From<&'a [u8]> for SourceBytes<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        Self::Borrowed(bytes)
    }
}
impl<'a> From<&'a Vec<u8>> for SourceBytes<'a> {
    fn from(bytes: &'a Vec<u8>) -> Self {
        Self::Borrowed(bytes)
    }
}
impl From<Arc<[u8]>> for SourceBytes<'_> {
    fn from(bytes: Arc<[u8]>) -> Self {
        Self::Shared(bytes)
    }
}

/// A ZIP reader over the source bytes. Cloning it opens another read handle:
/// the parsed directory is shared and the cursor is independent.
type Zip<'a> = ZipArchive<Cursor<SourceBytes<'a>>>;

/// Retain only the relationship-resolved consumer closure. Worksheet buffers
/// transfer to their plans; opaque members never enter this map.
pub(crate) struct Archive<'a> {
    /// The bytes `zip` reads, kept for the publisher.
    source: SourceBytes<'a>,
    zip: Zip<'a>,
    // ZIP 9 decodes names fallibly/lazily. Preserve stable repeated discovery
    // iteration and surface decoding errors once at the package boundary.
    names: Vec<String>,
    parts: BTreeMap<String, VerifiedPart>,
    provisional: Option<ReadOptions>,
    ordinary: Option<(ReadOptions, ConsumptionBudget)>,
}
struct VerifiedPart {
    bytes: Vec<u8>,
    actual: usize,
    failure: Option<IoError>,
}
impl<'a> std::ops::Deref for Archive<'a> {
    type Target = Zip<'a>;
    fn deref(&self) -> &Self::Target {
        &self.zip
    }
}
impl std::ops::DerefMut for Archive<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.zip
    }
}
#[cfg(test)]
thread_local! {
    static PART_BUFFER_GROWTHS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PART_INFLATES: std::cell::RefCell<BTreeMap<String, usize>> = const { std::cell::RefCell::new(BTreeMap::new()) };
    static AUDIT_BUFFER_PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(test)]
pub(super) fn retained_bytes(archive: &Archive<'_>) -> usize {
    archive.parts.values().map(|part| part.bytes.len()).sum()
}
#[cfg(test)]
pub(super) fn take_part_buffer_growths() -> usize {
    PART_BUFFER_GROWTHS.with(|n| n.replace(0))
}
#[cfg(test)]
fn record_inflate(name: &str) {
    PART_INFLATES.with(|counts| {
        *counts.borrow_mut().entry(name.to_owned()).or_default() += 1;
    });
}
#[cfg(test)]
pub(super) fn take_part_inflates() -> BTreeMap<String, usize> {
    PART_INFLATES.with(|counts| std::mem::take(&mut *counts.borrow_mut()))
}
#[cfg(test)]
pub(super) fn take_audit_buffer_peak() -> usize {
    AUDIT_BUFFER_PEAK.with(|peak| peak.replace(0))
}
#[derive(Debug)]
pub(super) struct Relationship {
    pub kind: String,
    pub target: Option<String>,
}
#[derive(Debug)]
pub(crate) struct Sheet {
    pub name: String,
    pub part: String,
    pub inert: bool,
    pub kind: &'static str,
    /// `sheet/@sheetId`, the key of `xl/calcChain.xml` entries.
    pub sheet_id: u32,
    pub tables: BTreeMap<String, String>,
}
fn u16_at(bytes: &[u8], offset: usize) -> Result<usize, IoError> {
    let b = bytes
        .get(offset..offset + 2)
        .ok_or_else(|| unsupported("truncated ZIP metadata", "XLSX package"))?;
    Ok(u16::from_le_bytes([b[0], b[1]]) as usize)
}
fn u32_at(bytes: &[u8], offset: usize) -> Result<usize, IoError> {
    let b = bytes
        .get(offset..offset + 4)
        .ok_or_else(|| unsupported("truncated ZIP metadata", "XLSX package"))?;
    Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize)
}
fn checked_end(start: usize, length: usize, bound: usize) -> Result<usize, IoError> {
    start
        .checked_add(length)
        .filter(|end| *end <= bound)
        .ok_or_else(|| unsupported("ZIP metadata range", "XLSX package"))
}
fn part_name(name: &str) -> Result<(), IoError> {
    if name.is_empty() || name.starts_with('/') || name.contains(['\\', '\0', ':', '?', '#', '%']) {
        return Err(unsupported("non-canonical ZIP part name", "XLSX package"));
    }
    let name = name.strip_suffix('/').unwrap_or(name);
    if name.split('/').any(|p| matches!(p, "" | "." | "..")) {
        return Err(unsupported("non-canonical ZIP part path", "XLSX package"));
    }
    Ok(())
}
/// One audited ZIP32 member, in central-directory order.
#[derive(Debug)]
pub(super) struct Member {
    /// Offset and length of the central-directory record.
    pub central: usize,
    pub central_len: usize,
    /// Offsets of the local header, the payload, the payload end and the
    /// member end (after its data descriptor, if any).
    pub local: usize,
    pub data: usize,
    pub data_end: usize,
    pub end: usize,
}
/// The audited directory: its start, its end record and every member.
#[derive(Debug)]
pub(super) struct Directory {
    pub start: usize,
    pub footer: usize,
    pub members: Vec<Member>,
}
/// General-purpose flags admitted: deflate option bits 1-2, data
/// descriptor (bit 3) and UTF-8 names (bit 11).
const ADMITTED_FLAGS: usize = 0x0002 | 0x0004 | 0x0008 | 0x0800;
/// Encryption (bit 0), strong encryption (bit 6), masked directory (bit 13).
const ENCRYPTION_FLAGS: usize = 0x0001 | 0x0040 | 0x2000;
fn le16(bytes: &[u8], offset: usize) -> usize {
    u16::from_le_bytes([bytes[offset], bytes[offset + 1]]) as usize
}
/// Microsoft packaging growth hint (Excel, System.IO.Packaging): signature
/// 0xA028, the initially requested padding size (any value; Excel writes
/// the padding length or 0) and zero padding bytes.
fn growth_hint(data: &[u8]) -> bool {
    data.len() >= 4 && le16(data, 0) == 0xA028 && data[4..].iter().all(|b| *b == 0)
}
/// Info-ZIP extended timestamp: a flag byte (bits 0-2: mtime, atime,
/// ctime) and one 32-bit time per flag in local headers; central records
/// carry the modification time only, or every flagged time.
fn extended_timestamp(data: &[u8], central: bool) -> bool {
    let Some(&flags) = data.first() else {
        return false;
    };
    let all = 1 + 4 * (flags & 7).count_ones() as usize;
    flags & !7 == 0
        && (data.len() == all || (central && data.len() == 1 + 4 * (flags & 1) as usize))
}
/// Info-ZIP Unix UID/GID ("ux", version 1): sized UID, sized GID.
fn unix_owner(data: &[u8]) -> bool {
    let mut at = 1;
    if data.first() != Some(&1) {
        return false;
    }
    for _ in 0..2 {
        let Some(&size) = data.get(at) else {
            return false;
        };
        if !(1..=8).contains(&size) {
            return false;
        }
        at += 1 + size as usize;
    }
    at == data.len()
}
/// NTFS times: a zero reserved word and at most one attribute, tag 1 with
/// three 64-bit times.
fn ntfs_times(data: &[u8]) -> bool {
    data.len() >= 4
        && data[..4] == [0; 4]
        && (data.len() == 4 || (data.len() == 32 && le16(data, 4) == 1 && le16(data, 6) == 24))
}
/// Admit only metadata-only extra fields that do not change how member data
/// is located or decoded; every block is parsed in full.
fn extra_fields<const STRICT: bool>(
    block: &[u8],
    central: bool,
    name: &str,
) -> Result<(), IoError> {
    let mut seen = Vec::new();
    let mut at = 0;
    while at < block.len() {
        let malformed = || unsupported("malformed ZIP extra field", name);
        let header = block.get(at..at + 4).ok_or_else(malformed)?;
        let id = le16(header, 0);
        let data = block
            .get(at + 4..at + 4 + le16(header, 2))
            .ok_or_else(malformed)?;
        if STRICT && seen.contains(&id) {
            return Err(unsupported("duplicate ZIP extra field", name));
        }
        if STRICT {
            seen.push(id);
        }
        if !STRICT {
            if matches!(id, 0x0001 | 0x9901) {
                return Err(unsupported(
                    if id == 1 {
                        "ZIP64 member"
                    } else {
                        "encrypted ZIP member"
                    },
                    name,
                ));
            }
            at += 4 + data.len();
            continue;
        }
        let valid = match id {
            0xA220 => growth_hint(data),
            0x5455 => extended_timestamp(data, central),
            0x7875 => unix_owner(data),
            0x000A => ntfs_times(data),
            0x0001 => return Err(unsupported("ZIP64 member", name)),
            0x9901 => return Err(unsupported("encrypted ZIP member", name)),
            _ => {
                return Err(unsupported(
                    format!("unsupported ZIP extra field 0x{id:04X}"),
                    name,
                ));
            }
        };
        if !valid {
            return Err(unsupported(
                format!("malformed ZIP extra field 0x{id:04X}"),
                name,
            ));
        }
        at += 4 + data.len();
    }
    Ok(())
}
/// The single end-of-central-directory record whose comment ends the input.
fn footer(bytes: &[u8]) -> Result<usize, IoError> {
    let mut footers = Vec::new();
    for at in bytes.len().saturating_sub(65_557)..bytes.len().saturating_sub(21) {
        if bytes.get(at..at + 4) == Some(b"PK\x05\x06")
            && at + 22 + u16_at(bytes, at + 20)? == bytes.len()
        {
            footers.push(at);
        }
    }
    match footers[..] {
        [at] => Ok(at),
        _ => Err(unsupported("ambiguous/missing ZIP footer", "XLSX package")),
    }
}
/// Length of the data descriptor after `data_end`: 16 bytes with the
/// optional signature or 12 without. Its CRC-32 and 32-bit sizes must equal
/// the central record's; a ZIP64 descriptor never matches.
fn descriptor(bytes: &[u8], data_end: usize, central: &[u8], name: &str) -> Result<usize, IoError> {
    let signed = bytes
        .get(data_end..data_end + 16)
        .is_some_and(|d| d[..4] == *b"PK\x07\x08" && d[4..] == *central);
    let unsigned = bytes.get(data_end..data_end + 12) == Some(central);
    match (signed, unsigned) {
        (true, false) => Ok(16),
        (false, true) => Ok(12),
        (true, true) => Err(unsupported("ambiguous ZIP data descriptor", name)),
        (false, false) => Err(unsupported("ZIP data descriptor mismatch", name)),
    }
}
// The zip crate indexes members by name and can hide duplicate central-directory names.
// This is a bounded metadata audit, NOT a ZIP writer/decoder. It runs before
// the zip crate parses the directory. The central directory is authoritative; local
// headers and data descriptors must agree with it, and members must tile the
// bytes before the directory. ZIP64, encryption, entry comments, split
// archives and extra fields outside a metadata-only allow-list are refused.
pub(super) fn audit_directory(
    bytes: &[u8],
    options: &XlsxRecalculateOptions,
) -> Result<Directory, IoError> {
    audit_directory_with::<true>(bytes, &ReadOptions::from(options))
}

fn audit_directory_with<const STRICT: bool>(
    bytes: &[u8],
    options: &ReadOptions,
) -> Result<Directory, IoError> {
    let footer = footer(bytes)?;
    let count = u16_at(bytes, footer + 10)?;
    if count > options.limits.max_entries || count == u16::MAX as usize {
        return Err(unsupported(
            "ZIP entry count limit or ZIP64",
            "XLSX package",
        ));
    }
    let start = u32_at(bytes, footer + 16)?;
    if start.checked_add(u32_at(bytes, footer + 12)?) != Some(footer) {
        return Err(unsupported(
            "ZIP64 or inconsistent directory extent",
            "XLSX package",
        ));
    }
    if u16_at(bytes, footer + 4)? != 0
        || u16_at(bytes, footer + 6)? != 0
        || u16_at(bytes, footer + 8)? != count
    {
        return Err(unsupported(
            "inconsistent ZIP directory/footer",
            "XLSX package",
        ));
    }
    let mut at = start;
    let mut names = HashSet::new();
    let mut members = Vec::new();
    while bytes.get(at..at + 4) == Some(b"PK\x01\x02") {
        checkpoint(&options.cancel)?;
        let fixed_end = checked_end(at, 46, footer)?;
        let name_len = u16_at(bytes, at + 28)?;
        let extra_len = u16_at(bytes, at + 30)?;
        let comment_len = u16_at(bytes, at + 32)?;
        let end = checked_end(fixed_end, name_len + extra_len + comment_len, footer)?;
        let raw_name = &bytes[fixed_end..fixed_end + name_len];
        let name = std::str::from_utf8(raw_name)
            .map_err(|_| unsupported("non-UTF-8 ZIP name", "XLSX package"))?;
        part_name(name)?;
        if STRICT && !names.insert(name) {
            return Err(unsupported("duplicate ZIP member", "XLSX package"));
        }
        if (STRICT && names.len() > count) || (!STRICT && members.len() >= count) {
            return Err(unsupported(
                "inconsistent ZIP directory/footer",
                "XLSX package",
            ));
        }
        if STRICT && comment_len != 0 {
            return Err(unsupported("ZIP entry comment", name));
        }
        if u16_at(bytes, at + 34)? != 0 {
            return Err(unsupported("split ZIP archive", name));
        }
        let flags = u16_at(bytes, at + 8)?;
        if flags & ENCRYPTION_FLAGS != 0 {
            return Err(unsupported("encrypted ZIP member", name));
        }
        if flags & !ADMITTED_FLAGS != 0 {
            return Err(unsupported("unsupported ZIP general-purpose flags", name));
        }
        if !matches!(u16_at(bytes, at + 10)?, 0 | 8) {
            return Err(unsupported("unsupported ZIP compression method", name));
        }
        if !raw_name.is_ascii() && flags & (1 << 11) == 0 {
            return Err(unsupported("ambiguous ZIP name encoding", name));
        }
        let compressed = u32_at(bytes, at + 20)?;
        let expanded = u32_at(bytes, at + 24)?;
        let local = u32_at(bytes, at + 42)?;
        if [compressed, expanded, local].contains(&(u32::MAX as usize)) {
            return Err(unsupported("ZIP64 member", name));
        }
        extra_fields::<STRICT>(
            &bytes[fixed_end + name_len..fixed_end + name_len + extra_len],
            true,
            name,
        )?;
        checked_end(local, 30, start)?;
        if bytes.get(local..local + 4) != Some(b"PK\x03\x04") {
            return Err(unsupported("invalid ZIP local header", name));
        }
        let local_name_len = u16_at(bytes, local + 26)?;
        let local_extra = u16_at(bytes, local + 28)?;
        let data = checked_end(local + 30, local_name_len + local_extra, start)?;
        if bytes.get(local + 30..local + 30 + local_name_len) != Some(raw_name)
            || u16_at(bytes, local + 4)? != u16_at(bytes, at + 6)?
            || u16_at(bytes, local + 6)? != flags
            || bytes[local + 8..local + 14] != bytes[at + 10..at + 16]
        {
            return Err(unsupported("inconsistent ZIP local/central metadata", name));
        }
        extra_fields::<STRICT>(&bytes[data - local_extra..data], false, name)?;
        let central = &bytes[at + 16..at + 28];
        let data_end = checked_end(data, compressed, start)?;
        let member_end = if flags & 8 == 0 {
            if bytes[local + 14..local + 26] != *central {
                return Err(unsupported("inconsistent ZIP local/central metadata", name));
            }
            data_end
        } else {
            // A deferred CRC/size field is zero or already final.
            if (0..3).any(|i| {
                let field = &bytes[local + 14 + 4 * i..local + 18 + 4 * i];
                field != [0; 4] && field != &central[4 * i..4 * i + 4]
            }) {
                return Err(unsupported("inconsistent ZIP local/central metadata", name));
            }
            let length = descriptor(bytes, data_end, central, name)?;
            checked_end(data_end, length, start)?
        };
        members.push(Member {
            central: at,
            central_len: end - at,
            local,
            data,
            data_end,
            end: member_end,
        });
        at = end;
    }
    if at != footer || members.len() != count {
        return Err(unsupported(
            "inconsistent ZIP directory/footer",
            "XLSX package",
        ));
    }
    // Members tile the bytes before the directory: no overlap, no gap.
    let mut ranges: Vec<_> = members.iter().map(|m| (m.local, m.end)).collect();
    ranges.sort_unstable();
    let mut next = 0;
    for (local, end) in ranges {
        if local < next {
            return Err(unsupported("overlapping ZIP members", "XLSX package"));
        }
        if STRICT && local > next {
            return Err(unsupported("unaccounted ZIP bytes", "XLSX package"));
        }
        next = end;
    }
    if STRICT && next != start {
        return Err(unsupported("unaccounted ZIP bytes", "XLSX package"));
    }
    Ok(Directory {
        start,
        footer,
        members,
    })
}
/// Parse the audited directory with the zip crate and confirm it agrees with the audit.
fn open<'a, const STRICT: bool>(
    source: SourceBytes<'a>,
    directory: &Directory,
) -> Result<Archive<'a>, IoError> {
    let archive = ZipArchive::new(Cursor::new(source.clone()))
        .map_err(|e| IoError::from_backend("zip", e))?;
    if (STRICT && archive.offset() != 0)
        || (STRICT && archive.len() != directory.members.len())
        || usize::try_from(archive.central_directory_start()).ok() != Some(directory.start)
    {
        return Err(unsupported(
            "prefixed or inconsistent ZIP archive",
            "XLSX package",
        ));
    }
    let names = archive
        .file_names()
        .map(|name| name.map(std::borrow::Cow::into_owned))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| IoError::from_backend("zip", error))?;
    Ok(Archive {
        source,
        zip: archive,
        names,
        parts: BTreeMap::new(),
        provisional: None,
        ordinary: None,
    })
}
impl<'a> Archive<'a> {
    pub(crate) fn file_names(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(String::as_str)
    }

    /// The package bytes this archive was admitted from.
    pub(crate) fn source(&self) -> &SourceBytes<'a> {
        &self.source
    }

    /// Another read handle over the same bytes and directory. Publication
    /// reads through one, so it needs no exclusive access to the admitted
    /// archive and leaves it exactly as admission did.
    fn reopen(&self) -> Zip<'a> {
        self.zip.clone()
    }

    pub(crate) fn take_consumption_budget(&mut self) -> ConsumptionBudget {
        self.ordinary.take().expect("ordinary archive budget").1
    }
}
/// Sum of the members' declared expanded sizes (the audit bounds each to
/// ZIP32; admission verified them against the decoded bytes).
pub(super) fn expanded_size(archive: &Archive<'_>) -> Result<usize, IoError> {
    let mut zip = archive.reopen();
    let mut total = 0usize;
    for i in 0..zip.len() {
        let size = zip
            .by_index_raw(i)
            .map_err(|e| IoError::from_backend("zip", e))?
            .size();
        total = usize::try_from(size)
            .ok()
            .and_then(|size| total.checked_add(size))
            .ok_or_else(|| unsupported("ZIP expanded-size overflow", "workbook"))?;
    }
    Ok(total)
}
/// The declared expanded size of one member.
pub(super) fn declared_size(archive: &Archive<'_>, name: &str) -> Result<usize, IoError> {
    let size = archive
        .reopen()
        .by_name(name)
        .map_err(|e| IoError::from_backend("zip", e))?
        .size();
    Ok(size as usize)
}
pub(super) fn admit<'a>(
    source: impl Into<SourceBytes<'a>>,
    options: &XlsxRecalculateOptions,
) -> Result<Archive<'a>, IoError> {
    admit_source(source.into(), &ReadOptions::from(options), |archive| {
        ownership::audit(archive, options)
    })
}

/// Parse bounded package structure independently of publication admission.
/// Strict binding is injected at this boundary so clock/name/output options
/// never enter the common read rules. Compatible keeps structural/index checks
/// but decodes only selected parts, under its persistent actual-output budget.
pub(super) fn admit_with<'a>(
    bytes: &'a [u8],
    options: &ReadOptions,
    strict: impl FnOnce(Archive<'a>) -> Result<Archive<'a>, IoError>,
) -> Result<Archive<'a>, IoError> {
    admit_source(SourceBytes::Borrowed(bytes), options, strict)
}

fn admit_source<'a>(
    source: SourceBytes<'a>,
    options: &ReadOptions,
    strict: impl FnOnce(Archive<'a>) -> Result<Archive<'a>, IoError>,
) -> Result<Archive<'a>, IoError> {
    checkpoint(&options.cancel)?;
    if source.len() > options.limits.max_input_bytes {
        return Err(unsupported("input byte limit", "XLSX package"));
    }
    match options.policy {
        ReadPolicy::Strict => {
            let directory = audit_directory_with::<true>(&source, options)?;
            strict(open::<true>(source, &directory)?)
        }
        ReadPolicy::Compatible => {
            let directory = audit_directory_with::<false>(&source, options)?;
            let mut archive = open::<false>(source, &directory)?;
            archive.ordinary = Some((options.clone(), ConsumptionBudget::default()));
            Ok(archive)
        }
    }
}

/// Open ordinary metadata without auditing unused or shadowed payloads.
/// The existing discovery handoff is retained, but no speculative part cache is
/// built: selected worksheet buffers move directly into their consumer.
pub(super) fn admit_retaining<'a, T>(
    bytes: &'a [u8],
    options: &ReadOptions,
    discover: impl FnOnce(&mut Archive<'a>) -> Result<(T, HashSet<String>), IoError>,
) -> Result<(Archive<'a>, T), IoError> {
    checkpoint(&options.cancel)?;
    if bytes.len() > options.limits.max_input_bytes {
        return Err(unsupported("input byte limit", "XLSX package"));
    }
    let mut archive = admit_with(bytes, options, |_| unreachable!("ordinary admission"))?;
    let (metadata, _) = discover(&mut archive)?;
    Ok((archive, metadata))
}

/// A part's XML without a leading UTF-8 byte order mark. Some writers begin
/// every part with one; readers locate cells by byte offset, so the mark is
/// removed once, where the part is read.
fn without_bom(mut bytes: Vec<u8>) -> Vec<u8> {
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        bytes.drain(..3);
    }
    bytes
}

pub(crate) fn read_part(
    archive: &mut Archive<'_>,
    name: &str,
    limit: usize,
) -> Result<Vec<u8>, IoError> {
    read_part_raw(archive, name, limit).map(without_bom)
}

fn read_part_raw(archive: &mut Archive<'_>, name: &str, limit: usize) -> Result<Vec<u8>, IoError> {
    if let Some((options, budget)) = &mut archive.ordinary {
        let mut options = options.clone();
        options.limits.max_worksheet_bytes = options.limits.max_worksheet_bytes.min(limit);
        return read_selected(&mut archive.zip, name, &options, budget);
    }
    if let Some(options) = archive.provisional.clone() {
        return ownership::bootstrap_read(archive, name, limit, &options);
    }
    read_verified(&archive.parts, &mut archive.zip, name, limit)
}

/// [`read_part`] through a shared reference, for publication: a retained
/// part is served as admission verified it and any other member is inflated
/// through a second read handle. Only a fully admitted strict archive has
/// such parts; a provisional or budgeted one is refused.
pub(crate) fn read_part_shared(
    archive: &Archive<'_>,
    name: &str,
    limit: usize,
) -> Result<Vec<u8>, IoError> {
    if archive.ordinary.is_some() || archive.provisional.is_some() {
        return Err(unsupported("shared read before strict admission", name));
    }
    read_verified(&archive.parts, &mut archive.reopen(), name, limit).map(without_bom)
}

/// A retained verified part, or the member inflated within `limit`.
fn read_verified<R: Read + Seek>(
    parts: &BTreeMap<String, VerifiedPart>,
    zip: &mut ZipArchive<R>,
    name: &str,
    limit: usize,
) -> Result<Vec<u8>, IoError> {
    if let Some(part) = parts.get(name) {
        if part.bytes.len() > limit {
            return Err(unsupported("XML part byte limit", name));
        }
        return Ok(part.bytes.clone());
    }
    let file = zip
        .by_name(name)
        .map_err(|e| IoError::from_backend("zip", e))?;
    #[cfg(test)]
    record_inflate(
        file.name()
            .map_err(|error| IoError::from_backend("zip", error))?
            .as_ref(),
    );
    // Package admission audited this member size; still bound both the
    // reservation and the actual read, including the over-limit probe byte.
    let capacity = usize::try_from(file.size())
        .unwrap_or(limit.saturating_add(1))
        .min(limit.saturating_add(1));
    let mut bytes = Vec::with_capacity(capacity);
    #[cfg(test)]
    let initial_capacity = bytes.capacity();
    file.take((limit as u64).saturating_add(1))
        .read_to_end(&mut bytes)?;
    #[cfg(test)]
    if bytes.capacity() > initial_capacity {
        PART_BUFFER_GROWTHS.with(|n| n.set(n.get().saturating_add(1)));
    }
    if bytes.len() > limit {
        return Err(unsupported("XML part byte limit", name));
    }
    Ok(bytes)
}
/// Move a worksheet's verified buffer to its retained marks/publication owner.
pub(super) fn take_part(
    archive: &mut Archive<'_>,
    name: &str,
    limit: usize,
) -> Result<Vec<u8>, IoError> {
    if archive.provisional.is_some() {
        return read_part(archive, name, limit);
    }
    if let Some(part) = archive.parts.remove(name) {
        if part.bytes.len() > limit {
            return Err(unsupported("XML part byte limit", name));
        }
        return Ok(without_bom(part.bytes));
    }
    read_part(archive, name, limit)
}
/// Parsed workbook-wide tables no longer need their raw XML after admission.
pub(super) fn release_value_metadata(archive: &mut Archive<'_>) {
    archive.parts.remove("xl/sharedStrings.xml");
    archive.parts.remove("xl/styles.xml");
}
pub(super) fn relationships(
    archive: &mut Archive<'_>,
    source: &str,
    options: &XlsxRecalculateOptions,
) -> Result<BTreeMap<String, Relationship>, IoError> {
    relationships_read(archive, source, &ReadOptions::from(options))
}

/// Extract relationships without publication-only identity/namespace proofs.
/// Compatible unresolved or incomplete declarations have no binding authority.
pub(super) fn relationships_read(
    archive: &mut Archive<'_>,
    source: &str,
    options: &ReadOptions,
) -> Result<BTreeMap<String, Relationship>, IoError> {
    match options.policy {
        ReadPolicy::Strict => relationships_inner::<true>(archive, source, options),
        ReadPolicy::Compatible => relationships_inner::<false>(archive, source, options),
    }
}

/// The relationship part of `source` (the package root when empty).
fn relationships_part(source: &str) -> String {
    let (parent, name) = source.rsplit_once('/').unwrap_or(("", source));
    if source.is_empty() {
        "_rels/.rels".into()
    } else if parent.is_empty() {
        format!("_rels/{name}.rels")
    } else {
        format!("{parent}/_rels/{name}.rels")
    }
}

fn relationships_inner<const STRICT: bool>(
    archive: &mut Archive<'_>,
    source: &str,
    options: &ReadOptions,
) -> Result<BTreeMap<String, Relationship>, IoError> {
    let part = relationships_part(source);
    let data = read_part(archive, &part, options.limits.max_worksheet_bytes)?;
    parse_relationships::<STRICT>(&data, source, &part, options)
}

/// The relationships declared by `data`, the bytes of `source`'s
/// relationship part `part`.
fn parse_relationships<const STRICT: bool>(
    data: &[u8],
    source: &str,
    part: &str,
    options: &ReadOptions,
) -> Result<BTreeMap<String, Relationship>, IoError> {
    let mut result = BTreeMap::new();
    crate::xlsx::xml::walk(data, options, |path, node| {
        if !matches!(node.kind, xml::Kind::Open { .. }) {
            return Ok(());
        }
        if STRICT && path.len() == 1 && !xml::path_is(path, xml::RELS, &["Relationships"]) {
            return Err(unsupported("relationship XML root/namespace", part));
        }
        if path.last().is_some_and(|e| e.local == "Relationship") {
            if STRICT && !xml::path_is(path, xml::RELS, &["Relationships", "Relationship"]) {
                return Err(unsupported("ambiguous relationship element", part));
            }
            if !STRICT
                && ["Id", "Type", "Target"]
                    .iter()
                    .any(|key| node.value(key).is_none())
            {
                return Ok(());
            }
            let mode = node.value("TargetMode");
            if STRICT && !matches!(mode, None | Some("Internal" | "External")) {
                return Err(unsupported("invalid relationship target mode", part));
            }
            let target = node.required("Target")?;
            if STRICT && mode != Some("External") && (target.contains('%') || target.contains("//"))
            {
                return Err(unsupported(
                    "encoded/non-canonical internal relationship target",
                    part,
                ));
            }
            let target = if mode == Some("External") {
                None
            } else {
                match crate::xlsx_path::resolve(source, target) {
                    Ok(target) => Some(target),
                    Err(error) if STRICT => return Err(error.into()),
                    Err(_) => return Ok(()),
                }
            };
            let rel = Relationship {
                kind: node.required("Type")?.to_owned(),
                target,
            };
            if result
                .insert(node.required("Id")?.to_owned(), rel)
                .is_some()
                && STRICT
            {
                return Err(unsupported("duplicate relationship ID", part));
            }
        }
        Ok(())
    })?;
    Ok(result)
}
/// Excel 2013 (x15) SpreadsheetML extension namespace.
const X15: &str = "http://schemas.microsoft.com/office/spreadsheetml/2010/11/main";
/// The workbook `ext` URI under which Excel 2013+ writes `x15:workbookPr`.
const X15_WORKBOOK_PR_EXT: &str = "{140A7094-0E35-4892-8432-C4D2E57EDEB5}";
/// Excel 2013+ writes `<x15:workbookPr chartTrackingRefBase="1"/>` in the
/// workbook `extLst`. Calamine matches `workbookPr` by local name and resets
/// its own 1904 flag from it, but that flag only reaches
/// `ExcelDateTime::is_1904`, which ingestion never reads: values are taken as
/// raw serials and the date system comes from the main `workbookPr` here.
/// Admit exactly Excel's form, once; refuse any other position, extension
/// URI or attribute (a `date1904` here would make the readers disagree).
fn x15_workbook_pr(
    path: &[xml::Element],
    node: &xml::Node,
    ext_uri: Option<&str>,
    seen: &mut bool,
) -> Result<(), IoError> {
    let placed = path.len() == 4
        && xml::path_is(&path[..3], xml::MAIN, &["workbook", "extLst", "ext"])
        && ext_uri.is_some_and(|u| u.eq_ignore_ascii_case(X15_WORKBOOK_PR_EXT));
    if !placed || std::mem::replace(seen, true) {
        return Err(unsupported(
            "foreign workbook metadata lookalike",
            "misplaced or duplicate x15:workbookPr",
        ));
    }
    if let xml::Kind::Open { attributes, .. } = &node.kind {
        for a in attributes.iter() {
            if !(a.ns.is_empty()
                && a.local == "chartTrackingRefBase"
                && matches!(&*a.value, "0" | "1" | "false" | "true"))
            {
                return Err(unsupported(
                    "foreign workbook metadata lookalike",
                    format!("x15:workbookPr attribute {}", a.qualified),
                ));
            }
        }
    }
    Ok(())
}
/// The workbook as discovered from its package.
pub(super) struct Discovery {
    pub precision_as_displayed: bool,
    pub calculation_properties: Option<crate::calc_pr::ParsedCalcProperties>,
    pub sheets: Vec<Sheet>,
    pub date_system: formualizer_common::DateSystem,
    /// The single relationship-resolved sheet metadata part, if any.
    pub metadata: Option<String>,
    /// External link parts in `externalReference` order: `[n]` is entry `n - 1`.
    pub external_links: Vec<String>,
    /// Every defined name: `(name, formula text, localSheetId)`.
    pub defined_names: Vec<(String, String, Option<usize>)>,
}
/// Workbook discovery.
pub(super) fn discover(
    archive: &mut Archive<'_>,
    options: &XlsxRecalculateOptions,
) -> Result<Discovery, IoError> {
    let root = relationships(archive, "", options)?;
    if root.values().any(|r| r.kind.contains("digital-signature")) {
        return Err(unsupported(
            "package digital signature",
            "root relationships",
        ));
    }
    let document_type = format!("{}/officeDocument", xml::OFFICE);
    let documents: Vec<_> = root.values().filter(|r| r.kind == document_type).collect();
    if documents.len() != 1 || documents[0].target.as_deref() != Some("xl/workbook.xml") {
        return Err(unsupported(
            "unsupported officeDocument mapping",
            "cache-only ingestion requires xl/workbook.xml",
        ));
    }
    let relations = relationships(archive, "xl/workbook.xml", options)?;
    for rel in relations.values() {
        if (rel.kind.ends_with("/externalLink")
            && rel.kind != crate::xlsx::recalculate::external_links::LINK_RELATIONSHIP)
            || rel.kind.contains("digital-signature")
        {
            return Err(unsupported(
                "external workbook link/signature",
                "workbook relationships",
            ));
        }
        for (kind, expected) in [
            ("styles", "xl/styles.xml"),
            ("sharedStrings", "xl/sharedStrings.xml"),
        ] {
            if rel.kind == format!("{}/{kind}", xml::OFFICE)
                && rel.target.as_deref() != Some(expected)
            {
                return Err(unsupported("unsupported adapter metadata mapping", kind));
            }
        }
    }
    let metadata = sheet_metadata_part(archive, &relations, options)?;
    let data = read_part(
        archive,
        "xl/workbook.xml",
        options.limits.max_worksheet_bytes,
    )?;
    let mut sheets = Vec::new();
    let mut names = HashSet::new();
    let mut targets = HashSet::new();
    let mut epoch = formualizer_common::DateSystem::Excel1900;
    let mut precision_as_displayed = false;
    let mut calculation_properties = None;
    let mut workbook_pr = false;
    let mut ext_uri: Option<String> = None;
    let mut x15_seen = false;
    let mut metadata_sections = HashSet::new();
    let mut defined_names = HashSet::new();
    let mut sheet_ids = HashSet::new();
    let mut external_links = Vec::new();
    let mut name_formulas: Vec<(String, String, Option<usize>)> = Vec::new();
    let mut name_open = false;
    #[cfg(not(feature = "system-clock"))]
    let mut clock_name: Option<(String, String)> = None;
    read_workbook(&data, &ReadOptions::from(options), |path, node| {
        if xml::path_is(
            path,
            xml::MAIN,
            &["workbook", "definedNames", "definedName"],
        ) {
            match &node.kind {
                xml::Kind::Open { empty, .. } => {
                    let scope = node
                        .value("localSheetId")
                        .map(str::parse::<usize>)
                        .transpose()
                        .map_err(|_| unsupported("invalid defined-name scope", "workbook XML"))?;
                    name_formulas.push((node.required("name")?.to_owned(), String::new(), scope));
                    name_open = !empty;
                }
                xml::Kind::Text(text) if name_open => {
                    if let Some((_, formula, _)) = name_formulas.last_mut() {
                        formula.push_str(text);
                    }
                }
                xml::Kind::Close => name_open = false,
                _ => {}
            }
        }
        #[cfg(not(feature = "system-clock"))]
        if xml::path_is(
            path,
            xml::MAIN,
            &["workbook", "definedNames", "definedName"],
        ) {
            match &node.kind {
                xml::Kind::Open { empty: false, .. } => {
                    clock_name = Some((node.required("name")?.to_owned(), String::new()))
                }
                xml::Kind::Text(text) => {
                    if let Some((_, formula)) = &mut clock_name {
                        formula.push_str(text);
                    }
                }
                xml::Kind::Close => {
                    if let Some((name, formula)) = clock_name.take() {
                        crate::xlsx::recalculate::wall_clock_guard::validate(
                            &formula,
                            &format!("defined name {name}"),
                            options,
                        )?;
                    }
                }
                _ => {}
            }
        }
        if !matches!(node.kind, xml::Kind::Open { .. }) {
            return Ok(());
        }
        let e = path.last().expect("open XML element");
        if path.len() == 1 && !xml::path_is(path, xml::MAIN, &["workbook"]) {
            return Err(unsupported("workbook XML root/namespace", "XLSX package"));
        }
        if xml::path_is(path, xml::MAIN, &["workbook", "extLst", "ext"]) {
            ext_uri = node.value("uri").map(str::to_owned);
        }
        if e.ns == X15 && e.local == "workbookPr" {
            x15_workbook_pr(path, &node, ext_uri.as_deref(), &mut x15_seen)?;
            return Ok(());
        }
        if [
            "workbook",
            "sheets",
            "sheet",
            "definedNames",
            "definedName",
            "workbookPr",
            "calcPr",
        ]
        .contains(&e.local)
            && e.ns != xml::MAIN
        {
            return Err(unsupported("foreign workbook metadata lookalike", e.local));
        }
        if matches!(
            e.local,
            "sheets" | "definedNames" | "calcPr" | "externalReferences"
        ) && (!xml::path_is(path, xml::MAIN, &["workbook", e.local])
            || !metadata_sections.insert(e.local))
        {
            return Err(unsupported(
                "duplicate/misplaced workbook metadata",
                "workbook XML",
            ));
        }
        if e.local == "definedName" {
            if !xml::path_is(
                path,
                xml::MAIN,
                &["workbook", "definedNames", "definedName"],
            ) {
                return Err(unsupported("misplaced defined name", "workbook XML"));
            }
            let scope = node
                .value("localSheetId")
                .map(str::parse::<usize>)
                .transpose()
                .map_err(|_| unsupported("invalid defined-name scope", "workbook XML"))?;
            if !defined_names.insert((scope, node.required("name")?.to_ascii_lowercase())) {
                return Err(unsupported("duplicate defined name", "workbook XML"));
            }
        }
        if e.local == "calcPr" {
            use crate::calc_pr::ParsedCalcProperties;
            if let xml::Kind::Open { attributes, .. } = &node.kind
                && attributes.iter().any(|attribute| {
                    attribute.qualified.contains(':')
                        && ParsedCalcProperties::ATTRIBUTE_NAMES.contains(&attribute.local)
                })
            {
                return Err(unsupported(
                    "foreign calculation-property lookalike",
                    "calcPr",
                ));
            }
            let properties = ParsedCalcProperties::from_attributes(
                ParsedCalcProperties::ATTRIBUTE_NAMES
                    .into_iter()
                    .filter_map(|key| node.value(key).map(|value| (key, value))),
            );
            // Absence and invalid precision remain distinct in the retained
            // properties. Publication policy for invalid precision is resolved
            // separately from the existing valid precision-as-displayed guard.
            precision_as_displayed = properties.full_precision == Some(false);
            calculation_properties = Some(properties);
        }
        if e.local == "workbookPr" {
            if workbook_pr || !xml::path_is(path, xml::MAIN, &["workbook", "workbookPr"]) {
                return Err(unsupported(
                    "duplicate/misplaced workbookPr",
                    "workbook XML",
                ));
            }
            workbook_pr = true;
            epoch = match node.value("date1904") {
                None | Some("0" | "false") => formualizer_common::DateSystem::Excel1900,
                Some("1" | "true") => formualizer_common::DateSystem::Excel1904,
                _ => return Err(unsupported("invalid workbook date system", "workbook XML")),
            };
        }
        if e.local == "externalReference" {
            if !xml::path_is(
                path,
                xml::MAIN,
                &["workbook", "externalReferences", "externalReference"],
            ) {
                return Err(unsupported("misplaced external reference", "workbook XML"));
            }
            let id = node
                .attribute(xml::OFFICE, "id")
                .ok_or_else(|| unsupported("missing external link relationship", "workbook XML"))?;
            let rel = relations
                .get(&*id.value)
                .filter(|r| r.kind == crate::xlsx::recalculate::external_links::LINK_RELATIONSHIP)
                .ok_or_else(|| unsupported("missing external link relationship", "workbook XML"))?;
            let part = rel
                .target
                .clone()
                .filter(|t| archive.file_names().any(|n| n == t))
                .ok_or_else(|| unsupported("missing external link part", "workbook XML"))?;
            if external_links.contains(&part) {
                return Err(unsupported(
                    "duplicate external link target",
                    "workbook XML",
                ));
            }
            external_links.push(part);
        }
        if e.local == "sheet" {
            if !xml::path_is(path, xml::MAIN, &["workbook", "sheets", "sheet"]) {
                return Err(unsupported("misplaced sheet declaration", "workbook XML"));
            }
            let sheet_id = node
                .required("sheetId")?
                .parse::<u32>()
                .map_err(|_| unsupported("invalid sheet ID", "workbook XML"))?;
            if sheet_id == 0 || !sheet_ids.insert(sheet_id) {
                return Err(unsupported("duplicate/invalid sheet ID", "workbook XML"));
            }
            let name = node.required("name")?;
            if !names.insert(name.to_lowercase()) {
                return Err(unsupported("duplicate sheet name", "workbook XML"));
            }
            let id = node
                .attribute(xml::OFFICE, "id")
                .ok_or_else(|| unsupported("missing sheet relationship", "workbook XML"))?;
            if id.qualified != "r:id" {
                return Err(unsupported(
                    "adapter requires r:id sheet attribute",
                    "workbook XML",
                ));
            }
            let rel = relations.get(&*id.value);
            if id.value.is_empty() && rel.is_none() {
                sheets.push(Sheet {
                    name: name.to_owned(),
                    part: String::new(),
                    inert: true,
                    kind: "",
                    sheet_id,
                    tables: BTreeMap::new(),
                });
                return Ok(());
            }
            let rel =
                rel.ok_or_else(|| unsupported("missing worksheet relationship", "workbook XML"))?;
            let inert = rel.kind == format!("{}/chartsheet", xml::OFFICE)
                || rel.kind == format!("{}/dialogsheet", xml::OFFICE);
            let kind = if rel.kind == format!("{}/chartsheet", xml::OFFICE) {
                "chartsheet"
            } else if rel.kind == format!("{}/dialogsheet", xml::OFFICE) {
                "dialogsheet"
            } else {
                "worksheet"
            };
            if !inert && rel.kind != format!("{}/worksheet", xml::OFFICE) {
                return Err(unsupported("non-worksheet sheet", "workbook XML"));
            }
            let part = rel
                .target
                .clone()
                .ok_or_else(|| unsupported("external worksheet", "workbook XML"))?;
            if inert && !archive.file_names().any(|name| name == part) {
                return Err(unsupported("missing non-worksheet part", "workbook XML"));
            }
            if !targets.insert(part.clone()) {
                return Err(unsupported("duplicate worksheet target", "workbook XML"));
            }
            sheets.push(Sheet {
                name: name.to_owned(),
                part,
                inert,
                kind,
                sheet_id,
                tables: BTreeMap::new(),
            });
        }
        Ok(())
    })?;
    if sheets.is_empty() {
        return Err(unsupported("workbook without worksheets", "XLSX package"));
    }
    if defined_names
        .iter()
        .any(|(scope, _)| scope.is_some_and(|i| i >= sheets.len()))
    {
        return Err(unsupported(
            "out-of-range defined-name scope",
            "workbook XML",
        ));
    }
    for (name, root) in [
        ("xl/styles.xml", "styleSheet"),
        ("xl/sharedStrings.xml", "sst"),
    ] {
        if archive.file_names().any(|n| n == name) {
            let kind = if root == "sst" {
                "sharedStrings"
            } else {
                "styles"
            };
            if !relations.values().any(|r| {
                r.kind == format!("{}/{kind}", xml::OFFICE) && r.target.as_deref() == Some(name)
            }) {
                return Err(unsupported("unrelated adapter metadata part", name));
            }
            validate_aux(archive, name, root, options)?;
        }
    }
    let mut table_targets = HashSet::new();
    for sheet in &mut sheets {
        if sheet.inert {
            continue;
        }
        let (parent, name) = sheet.part.rsplit_once('/').unwrap_or(("", &sheet.part));
        let rel_part = format!("{parent}/_rels/{name}.rels");
        if archive.file_names().any(|n| n == rel_part) {
            for (id, rel) in relationships(archive, &sheet.part, options)? {
                if rel.kind == format!("{}/queryTable", xml::OFFICE) {
                    return Err(unsupported(
                        "connection-backed worksheet table",
                        &sheet.part,
                    ));
                }
                if rel.kind == format!("{}/table", xml::OFFICE) {
                    let target = rel
                        .target
                        .ok_or_else(|| unsupported("external table relationship", &sheet.part))?;
                    if !archive.file_names().any(|n| n == target)
                        || !table_targets.insert(target.clone())
                    {
                        return Err(unsupported("missing/duplicate table target", &sheet.part));
                    }
                    sheet.tables.insert(id, target);
                }
            }
        }
    }
    if relations
        .values()
        .filter(|r| r.kind == crate::xlsx::recalculate::external_links::LINK_RELATIONSHIP)
        .count()
        != external_links.len()
    {
        return Err(unsupported(
            "unreferenced external link relationship",
            "workbook relationships",
        ));
    }
    content_types::validate(
        archive,
        &sheets,
        metadata.as_deref(),
        &external_links,
        options,
    )?;
    Ok(Discovery {
        precision_as_displayed,
        calculation_properties,
        sheets,
        date_system: epoch,
        metadata,
        external_links,
        defined_names: name_formulas,
    })
}
/// The workbook relationship part.
pub(super) const WORKBOOK_RELS: &str = "xl/_rels/workbook.xml.rels";
/// Append one `Relationship` element to a validated relationship part.
/// The new `Id` is `rId<n>` with `n` above every existing numeric `rIdN`,
/// so it collides with no existing ID; all other bytes are kept.
pub(super) fn add_relationship(
    archive: &Archive<'_>,
    source: &str,
    kind: &str,
    target: &str,
    options: &XlsxRecalculateOptions,
) -> Result<Vec<u8>, IoError> {
    let part = relationships_part(source);
    let resolved = crate::xlsx_path::resolve(source, target)?;
    let data = read_part_shared(archive, &part, options.limits.max_worksheet_bytes)?;
    let existing = parse_relationships::<true>(&data, source, &part, &ReadOptions::from(options))?;
    if existing
        .values()
        .any(|r| r.kind == kind || r.target.as_deref() == Some(resolved.as_str()))
    {
        return Err(unsupported("duplicate package relationship", &part));
    }
    let next = existing
        .keys()
        .filter_map(|id| id.strip_prefix("rId")?.parse::<u64>().ok())
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| unsupported("relationship ID overflow", &part))?;
    let id = format!("rId{next}");
    if existing.contains_key(&id) {
        return Err(unsupported("relationship ID collision", &part));
    }
    let element = |prefix: &str| {
        format!("<{prefix}Relationship Id=\"{id}\" Type=\"{kind}\" Target=\"{target}\"/>")
    };
    append_child(&data, &part, element, options)
}
/// The relationship part of `source` without the relationships whose target
/// is one of `targets`, or `None` when it has none. Every other byte is
/// kept.
pub(super) fn remove_relationships(
    archive: &Archive<'_>,
    source: &str,
    targets: &[String],
    options: &XlsxRecalculateOptions,
) -> Result<Option<Vec<u8>>, IoError> {
    let part = relationships_part(source);
    let data = read_part_shared(archive, &part, options.limits.max_worksheet_bytes)?;
    let spans = element_spans(&data, options, |node| {
        node.value("TargetMode") != Some("External")
            && node.value("Target").is_some_and(|t| {
                crate::xlsx_path::resolve(source, t)
                    .is_ok_and(|resolved| targets.contains(&resolved))
            })
    })?;
    if spans.is_empty() {
        return Ok(None);
    }
    let patches = spans
        .into_iter()
        .map(|span| crate::xlsx::recalculate::Patch {
            span,
            replacement: Vec::new(),
        })
        .collect();
    crate::xlsx::recalculate::apply_patches(&data, patches, options.limits.max_worksheet_bytes)
        .map(Some)
}
/// The spans of the root's child elements that `matches`, each from its
/// start tag through its end tag (or the whole self-closing element).
fn element_spans(
    data: &[u8],
    options: &XlsxRecalculateOptions,
    matches: impl Fn(&xml::Node<'_, '_>) -> bool,
) -> Result<Vec<std::ops::Range<usize>>, IoError> {
    let mut spans = Vec::new();
    let mut open = None;
    xml::walk(data, options, |path, node| {
        if path.len() != 2 {
            return Ok(());
        }
        match node.kind {
            xml::Kind::Open { empty, .. } if matches(&node) => {
                if empty {
                    spans.push(node.span.clone());
                } else {
                    open = Some(node.span.start);
                }
            }
            xml::Kind::Close => {
                if let Some(start) = open.take() {
                    spans.push(start..node.span.end);
                }
            }
            _ => {}
        }
        Ok(())
    })?;
    Ok(spans)
}
/// Insert one child element at the end of the root element (expanding a
/// self-closing root), in the root's prefix. Every other byte is kept.
pub(super) fn append_child(
    data: &[u8],
    part: &str,
    element: impl FnOnce(&str) -> String,
    options: &XlsxRecalculateOptions,
) -> Result<Vec<u8>, IoError> {
    let mut root: Option<(String, std::ops::Range<usize>, bool)> = None;
    let mut close = None;
    xml::walk(data, options, |path, node| {
        match node.kind {
            xml::Kind::Open { empty, .. } if path.len() == 1 => {
                root = Some((path[0].qualified.to_owned(), node.span.clone(), empty));
            }
            xml::Kind::Close if path.len() == 1 => close = Some(node.span.start),
            _ => {}
        }
        Ok(())
    })?;
    let (qualified, open, empty) = root.ok_or_else(|| unsupported("missing XML root", part))?;
    let prefix = qualified
        .rsplit_once(':')
        .map_or(String::new(), |(p, _)| format!("{p}:"));
    let child = element(&prefix);
    let patch = if empty {
        crate::xlsx::recalculate::Patch {
            span: open.end - 2..open.end,
            replacement: format!(">{child}</{qualified}>").into_bytes(),
        }
    } else {
        let at = close.ok_or_else(|| unsupported("unbalanced XML root", part))?;
        crate::xlsx::recalculate::Patch {
            span: at..at,
            replacement: child.into_bytes(),
        }
    };
    crate::xlsx::recalculate::apply_patches(data, vec![patch], options.limits.max_worksheet_bytes)
}
/// Re-audit a package that gained members: the bounded ZIP directory audit,
/// workbook discovery with its relationship/content-type agreement and the
/// sheet metadata part, read in full (CRC-checked) and parsed.
pub(super) fn check_output(bytes: &[u8], options: &XlsxRecalculateOptions) -> Result<(), IoError> {
    let directory = audit_directory(bytes, options)?;
    let mut archive = open::<true>(SourceBytes::Borrowed(bytes), &directory)?;
    let part = discover(&mut archive, options)?
        .metadata
        .ok_or_else(|| unsupported("unrelated added metadata part", "XLSX output"))?;
    crate::xlsx::recalculate::dynamic_metadata::parse(&mut archive, &part, options)?;
    Ok(())
}
/// Re-audit a package that lost members: the bounded ZIP directory audit and
/// workbook discovery with its relationship/content-type agreement.
pub(super) fn check_package(bytes: &[u8], options: &XlsxRecalculateOptions) -> Result<(), IoError> {
    let directory = audit_directory(bytes, options)?;
    let mut archive = open::<true>(SourceBytes::Borrowed(bytes), &directory)?;
    discover(&mut archive, options)?;
    Ok(())
}
/// Exactly zero or one internal sheetMetadata relationship whose target
/// exists. An `xl/metadata.xml` without that relationship is an unrelated
/// member unless the content types still declare it as sheet metadata.
fn sheet_metadata_part(
    archive: &mut Archive<'_>,
    relations: &BTreeMap<String, Relationship>,
    options: &XlsxRecalculateOptions,
) -> Result<Option<String>, IoError> {
    use crate::xlsx::recalculate::dynamic_metadata::{
        METADATA_PART, SHEET_METADATA_CONTENT_TYPE, SHEET_METADATA_RELATIONSHIP,
    };
    let mut part = None;
    for rel in relations
        .values()
        .filter(|r| r.kind == SHEET_METADATA_RELATIONSHIP)
    {
        let target = rel.target.clone().ok_or_else(|| {
            unsupported(
                "external sheet metadata relationship",
                "workbook relationships",
            )
        })?;
        if part.replace(target).is_some() {
            return Err(unsupported(
                "duplicate sheet metadata relationship",
                "workbook relationships",
            ));
        }
    }
    if let Some(name) = &part
        && !archive.file_names().any(|n| n == name)
    {
        return Err(unsupported("missing sheet metadata part", name));
    }
    if archive.file_names().any(|n| n == METADATA_PART)
        && part.as_deref() != Some(METADATA_PART)
        && content_types::overrides_of_type(archive, SHEET_METADATA_CONTENT_TYPE, options)?
            .iter()
            .any(|name| name == METADATA_PART)
    {
        return Err(unsupported("unrelated sheet metadata part", METADATA_PART));
    }
    Ok(part)
}
fn validate_aux(
    archive: &mut Archive<'_>,
    part: &str,
    root: &str,
    options: &XlsxRecalculateOptions,
) -> Result<(), IoError> {
    let data = if let Some(cached) = archive.parts.get(part) {
        if cached.bytes.len() > options.limits.max_worksheet_bytes {
            return Err(unsupported("XML part byte limit", part));
        }
        std::borrow::Cow::Borrowed(cached.bytes.as_slice())
    } else {
        std::borrow::Cow::Owned(read_part(
            archive,
            part,
            options.limits.max_worksheet_bytes,
        )?)
    };
    xml::walk(&data, options, |path, node| {
        if let xml::Kind::Open { .. } = node.kind {
            let e = path.last().expect("open XML element");
            if path.len() == 1 && (e.ns != xml::MAIN || e.local != root) {
                return Err(unsupported("auxiliary XML root/namespace", part));
            }
            if [
                "numFmt",
                "xf",
                "si",
                "t",
                "r",
                "table",
                "tableColumn",
                "tableColumns",
            ]
            .contains(&e.local)
                && e.ns != xml::MAIN
            {
                return Err(unsupported("foreign adapter metadata lookalike", part));
            }
            if matches!(e.local, "calculatedColumnFormula" | "totalsRowFormula") {
                return Err(unsupported("table-managed formula metadata", part));
            }
        }
        Ok(())
    })
}
/// The workbook's calculation-chain part, if it has a valid relationship to
/// an existing part. Evidence only: a missing or odd relationship is `None`.
pub(super) fn calc_chain_part(
    archive: &mut Archive<'_>,
    options: &XlsxRecalculateOptions,
) -> Option<String> {
    let kind = format!("{}/calcChain", xml::OFFICE);
    let relations = relationships(archive, "xl/workbook.xml", options).ok()?;
    let mut targets = relations
        .values()
        .filter(|r| r.kind == kind)
        .map(|r| r.target.clone());
    let target = targets.next()??;
    if targets.next().is_some() || !archive.file_names().any(|n| n == target) {
        return None;
    }
    Some(target)
}
/// What the package says about its calculation chain.
#[derive(Debug, PartialEq)]
pub(super) enum CalcChainParts {
    /// No relationship and no content type names one.
    Absent,
    /// One workbook relationship of the calculation-chain type names this
    /// member, and no other member is declared as a chain.
    One(String),
    /// Members named as a chain some other way: by several relationships,
    /// or by content type alone. They cannot be patched with confidence and
    /// are removed when a formula leaves the sheet.
    Unclear(Vec<String>),
}

/// The calculation chain members of the package: the targets of workbook
/// relationships of the calculation-chain type (transitional or strict) and
/// the members whose content type is the calculation chain's.
pub(super) fn calc_chain_parts(
    archive: &mut Archive<'_>,
    options: &XlsxRecalculateOptions,
) -> Result<CalcChainParts, IoError> {
    let relations = relationships(archive, "xl/workbook.xml", options)?;
    let related: Vec<String> = relations
        .values()
        .filter(|r| r.kind.ends_with("/relationships/calcChain"))
        .filter_map(|r| r.target.clone())
        .collect();
    let typed = content_types::overrides_of_type(archive, CALC_CHAIN_CONTENT_TYPE, options)?;
    let mut parts: Vec<String> = related
        .iter()
        .chain(&typed)
        .filter(|name| archive.file_names().any(|n| n == name.as_str()))
        .cloned()
        .collect();
    parts.sort();
    parts.dedup();
    Ok(match (related.as_slice(), parts.as_slice()) {
        (_, []) => CalcChainParts::Absent,
        ([target], [part]) if target == part => CalcChainParts::One(part.clone()),
        _ => CalcChainParts::Unclear(parts),
    })
}
const CALC_CHAIN_CONTENT_TYPE: &str =
    "application/vnd.openxmlformats-officedocument.spreadsheetml.calcChain+xml";
