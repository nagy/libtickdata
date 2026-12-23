//! The cached bar series: one rkyv archive of columnar bar chunks.
//!
//! [`crate::cache`] puts the whole series in one store path.  The store makes
//! that path atomic — it appears whole or not at all — so a reader that finds it
//! finds every bar, and nothing has to count chunks or prove completeness.
//!
//! Inside, the payload is shaped for a reader that maps it rather than loads it:
//!
//! - bars are grouped into [`CHUNK_BARS`]-sized chunks, so a chunk decodes on
//!   its own thread and the whole series never has to be one allocation;
//! - a column inside a chunk is a packed vector of mantissas plus one scale, so
//!   a price costs eight bytes rather than the sixteen a [`Decimal`] takes, and
//!   a pass that reads one field strides eight bytes instead of a whole bar;
//! - a zero mantissa is `Quantity::zero()` on the way out, which reconstructs
//!   the aggregator's exact zero without a per-column scale rule;
//! - the archive carries the series' own edges, so the extent needs no decoded
//!   bar.
//!
//! Nothing compresses it.  A zstd frame would have to be inflated into a heap
//! buffer before it could be mapped, and mapping is the point: the payload is
//! page cache, shared and evictable, not 120 bytes of `OhlcvBar` per bar in
//! anonymous memory.
//!
//! The archive carries no format version of its own: [`MAGIC`] names the form,
//! and the cache key carries [`crate::program_id`], which carries
//! `CACHE_EPOCH`.  The layout is also whatever rkyv's format-control features say
//! it is — `big_endian`, `pointer_width_*`, `unaligned` — and cargo unifies
//! features across the graph, so one dependency enabling one of those changes
//! every archive's bytes.  `the_archive_layout_is_pinned` is what notices.  A
//! payload that fails validation is a cache miss, never an error.

use rayon::prelude::*;
use rkyv::{Archive, Deserialize, Serialize};
use rust_decimal::Decimal;
use tracing::warn;

use crate::{
    bar::OhlcvBar,
    tick::{Price, Quantity, Symbol, Timestamp},
};

/// The first field of every archive this module writes, version-tagged.
///
/// The version byte moves with the archive's *layout* — a field, a column width
/// — and it must move together with `CACHE_EPOCH`.  rkyv's byte check proves
/// that a payload is structurally sound, not that it is the layout this reader
/// expects: two archives that differ only in a column width both validate, and
/// the reader would take one for the other and read garbage.  The guard against
/// that is this byte plus the pinned-layout test below, not the check itself.
///
/// rkyv writes the root object at the *end* of the buffer, so this is not a
/// prefix of the blob: an archive is recognised by validating it, and the field
/// is the cheap self-check that the validation landed on ours.
const MAGIC: &[u8; 7] = b"TDTBAR\x02";

/// Bars per archived chunk.
///
/// Large enough that the chunk vector stays a rounding error and the archive's
/// per-chunk overhead is noise, small enough that a year of minute bars is
/// dozens of chunks for the parallel read to spread over the available cores.
const CHUNK_BARS: usize = 32 * 1024;

/// One cache entry: the series' bars in chunks.
#[derive(Archive, Serialize, Deserialize)]
struct BarArchive {
    /// [`MAGIC`], so a blob of another form cannot pass the byte check.
    magic: [u8; 7],
    /// Rows the source skipped on the way to these bars, so a cache hit reports
    /// what a cold read would.
    skipped: u64,
    /// The bars, in time order.
    chunks: Vec<BarChunk>,
}

/// One chunk of bars, column by column.
///
/// Every price in a chunk shares [`Self::price_scale`] and every volume shares
/// [`Self::volume_scale`]; the symbol is stored once because a series holds one
/// instrument.  A mantissa is eight bytes: the value is a rescaled [`Decimal`]
/// mantissa, and an entry whose mantissa does not fit an `i64` is not written
/// (the caller then runs uncached).
#[derive(Archive, Serialize, Deserialize)]
struct BarChunk {
    symbol: String,
    price_scale: u32,
    volume_scale: u32,
    opens: Vec<i64>,
    highs: Vec<i64>,
    lows: Vec<i64>,
    closes: Vec<i64>,
    volumes: Vec<i64>,
    ts_opens: Vec<i64>,
    ts_closes: Vec<i64>,
    tick_counts: Vec<u64>,
}

/// Serialize `bars` into a cache entry blob, or `None` when a mantissa does not
/// fit the eight bytes a column entry takes.
///
/// Each column is written at the widest scale its values carry, and narrower
/// values are rescaled up, which never rounds.  The whole entry is written at
/// once, so the store path is atomic: a reader that finds the path finds every
/// bar.
pub fn encode(bars: &[OhlcvBar], skipped: u64) -> Option<Vec<u8>> {
    let chunks = chunks_of(bars)?;
    let archive = BarArchive {
        magic: *MAGIC,
        skipped,
        chunks,
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&archive).ok()?;
    Some(bytes.to_vec())
}

/// The entry's chunks, or `None` when a mantissa overflows a column entry.
fn chunks_of(bars: &[OhlcvBar]) -> Option<Vec<BarChunk>> {
    let price_scale = max_scale(bars.iter().flat_map(|b| {
        [
            b.open.value(),
            b.high.value(),
            b.low.value(),
            b.close.value(),
        ]
    }))?;
    // A series whose volumes are all zero has no scale to take; every mantissa is
    // then zero and any scale reconstructs it.
    let volume_scale = max_scale(
        bars.iter()
            .map(|b| b.volume.value())
            .filter(|v| !v.is_zero()),
    )
    .unwrap_or(0);

    let mut chunks = Vec::with_capacity(bars.len().div_ceil(CHUNK_BARS));
    for chunk in bars.chunks(CHUNK_BARS) {
        chunks.push(BarChunk::of(chunk, price_scale, volume_scale)?);
    }
    Some(chunks)
}

impl BarChunk {
    /// One chunk's columns, rescaled to the entry's two scales; `None` when a
    /// mantissa does not fit the eight bytes a column entry takes.
    fn of(bars: &[OhlcvBar], price_scale: u32, volume_scale: u32) -> Option<Self> {
        let symbol = bars
            .first()
            .map_or_else(String::new, |b| b.symbol.as_str().to_owned());
        Some(Self {
            symbol,
            price_scale,
            volume_scale,
            opens: mantissas(bars.iter().map(|b| b.open.value()), price_scale)?,
            highs: mantissas(bars.iter().map(|b| b.high.value()), price_scale)?,
            lows: mantissas(bars.iter().map(|b| b.low.value()), price_scale)?,
            closes: mantissas(bars.iter().map(|b| b.close.value()), price_scale)?,
            volumes: mantissas(bars.iter().map(|b| b.volume.value()), volume_scale)?,
            ts_opens: bars
                .iter()
                .map(|b| i64::try_from(b.ts_open.as_nanosecond()).ok())
                .collect::<Option<Vec<_>>>()?,
            ts_closes: bars
                .iter()
                .map(|b| i64::try_from(b.ts_close.as_nanosecond()).ok())
                .collect::<Option<Vec<_>>>()?,
            tick_counts: bars.iter().map(|b| b.tick_count).collect(),
        })
    }
}

/// The first bar's open and the last bar's close, without decoding a bar.
///
/// The archive is written in time order, so the edges are the first chunk's
/// first timestamp and the last chunk's last one.
#[must_use]
pub fn extent(blob: &[u8]) -> Option<(i64, i64)> {
    with_archive(blob, |archived| {
        let first = archived.chunks.first()?.ts_opens.first()?;
        let last = archived.chunks.last()?.ts_closes.last()?;
        Some((first.to_native(), last.to_native()))
    })
    .flatten()
}

/// Run `read` over the validated archive `blob` holds, or answer `None` when the
/// blob is not one of ours.
fn with_archive<T>(blob: &[u8], read: impl FnOnce(&ArchivedBarArchive) -> T) -> Option<T> {
    aligned(blob, |bytes| {
        let archived = rkyv::access::<ArchivedBarArchive, rkyv::rancor::Error>(bytes).ok()?;
        (archived.magic == *MAGIC).then(|| read(archived))
    })
}

/// Run `read` on `bytes` aligned for rkyv, copying only when the buffer the
/// allocator handed back happens to be misaligned.
///
/// rkyv requires the bytes aligned to the root's alignment, which a `Vec<u8>`
/// does not promise: on a misaligned buffer every read would look corrupt and
/// re-aggregate.  So a misaligned blob is copied into an `AlignedVec` first — the
/// allocating path is the rare one, and a cache read may never fail its caller.
fn aligned<T>(bytes: &[u8], read: impl FnOnce(&[u8]) -> Option<T>) -> Option<T> {
    if (bytes.as_ptr() as usize).is_multiple_of(16) {
        return read(bytes);
    }
    let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    read(&aligned)
}

/// Rebuild every bar of an archive blob, or `None` when the blob is not an
/// archive this module wrote.
///
/// The chunks decode in parallel into one allocation, written straight into the
/// slice it will keep, so the output is the series the aggregation wrote whatever
/// the core count.
pub fn decode(blob: &[u8]) -> Option<(Vec<OhlcvBar>, u64)> {
    with_archive(blob, decode_archive).flatten()
}

/// Every bar of a validated archive, and the count it recorded.
fn decode_archive(archived: &ArchivedBarArchive) -> Option<(Vec<OhlcvBar>, u64)> {
    let chunks: Vec<&ArchivedBarChunk> = archived.chunks.iter().collect();
    let decoded: Vec<Option<Vec<OhlcvBar>>> =
        chunks.par_iter().map(|chunk| decode_chunk(chunk)).collect();
    Some((assemble(decoded)?, archived.skipped.to_native()))
}

/// The chunks' bars in the one vector the readers index.
///
/// A failed chunk makes the whole entry a miss: nothing here may panic over a
/// blob the byte check accepted but the columns disagree about.
#[allow(
    unsafe_code,
    reason = "the parallel fill writes each chunk into the slice it will keep and then sets the \
              length once; the SAFETY note below states why every element is initialized"
)]
fn assemble(decoded: Vec<Option<Vec<OhlcvBar>>>) -> Option<Vec<OhlcvBar>> {
    let mut chunked: Vec<Vec<OhlcvBar>> = Vec::with_capacity(decoded.len());
    for chunk in decoded {
        chunked.push(chunk?);
    }
    let total = chunked.iter().map(Vec::len).sum();
    let mut bars: Vec<OhlcvBar> = Vec::with_capacity(total);
    {
        // Each chunk owns one contiguous piece of the output, cut from the spare
        // capacity — so the worker writes where the bar will stay.
        let mut rest = bars.spare_capacity_mut();
        let mut pieces = Vec::with_capacity(chunked.len());
        for chunk in &chunked {
            let (head, tail) = rest.split_at_mut(chunk.len());
            pieces.push(head);
            rest = tail;
        }
        pieces
            .par_iter_mut()
            .zip(chunked.par_iter_mut())
            .for_each(|(piece, chunk)| {
                for (slot, bar) in piece.iter_mut().zip(chunk.drain(..)) {
                    slot.write(bar);
                }
            });
    }
    // SAFETY: the pieces partition `bars`'s spare capacity exactly (each piece is
    // its chunk's length and the chunks sum to `total`), and each piece was
    // filled by draining a chunk of exactly that length — so the first `total`
    // elements are initialized `OhlcvBar`s.  A panicking worker unwinds before
    // this line, leaving the Vec empty; the elements it wrote leak rather than
    // being read as uninitialized.
    unsafe { bars.set_len(total) };
    Some(bars)
}

/// One chunk's bars, in order.
fn decode_chunk(chunk: &ArchivedBarChunk) -> Option<Vec<OhlcvBar>> {
    // rkyv's byte check validates each vector on its own, so a damaged blob can
    // still present columns that disagree about how many bars there are.  The
    // columns are indexed together below, so a disagreement must be refused here:
    // a miss is a re-aggregation, a panic is a dead caller.
    let len = chunk.opens.len();
    let columns = [
        chunk.highs.len(),
        chunk.lows.len(),
        chunk.closes.len(),
        chunk.volumes.len(),
        chunk.ts_opens.len(),
        chunk.ts_closes.len(),
        chunk.tick_counts.len(),
    ];
    if columns.iter().any(|&n| n != len) {
        warn!("ignoring a bar cache chunk whose columns disagree at {len} bars");
        return None;
    }
    let symbol = Symbol::new(chunk.symbol.as_str()).ok()?;
    let price_scale = chunk.price_scale.to_native();
    let volume_scale = chunk.volume_scale.to_native();
    let mut bars = Vec::with_capacity(len);
    for i in 0..len {
        let price = |mantissa: i64| -> Option<Price> {
            Decimal::try_from_i128_with_scale(i128::from(mantissa), price_scale)
                .ok()
                .and_then(|decimal| Price::new(decimal).ok())
        };
        let volume = chunk.volumes[i].to_native();
        bars.push(OhlcvBar {
            symbol: symbol.clone(),
            open: price(chunk.opens[i].to_native())?,
            high: price(chunk.highs[i].to_native())?,
            low: price(chunk.lows[i].to_native())?,
            close: price(chunk.closes[i].to_native())?,
            // A zero mantissa is the aggregator's exact zero, at whatever scale
            // the column carries.
            volume: match volume {
                0 => Quantity::zero(),
                mantissa => {
                    let decimal =
                        Decimal::try_from_i128_with_scale(i128::from(mantissa), volume_scale)
                            .ok()?;
                    Quantity::new(decimal).ok()?
                }
            },
            ts_open: instant(chunk.ts_opens[i].to_native())?,
            ts_close: instant(chunk.ts_closes[i].to_native())?,
            tick_count: chunk.tick_counts[i].to_native(),
        });
    }
    Some(bars)
}

/// The widest scale among `values`, so every value is representable at it by
/// rescaling up — which never rounds.
fn instant(nanos: i64) -> Option<Timestamp> {
    Timestamp::from_nanosecond(i128::from(nanos)).ok()
}

fn max_scale(values: impl IntoIterator<Item = Decimal>) -> Option<u32> {
    values.into_iter().map(|value| value.scale()).max()
}

/// The exact mantissas of `values` expressed at `scale` (zero values stay zero),
/// or `None` when one of them does not fit the eight bytes a column entry takes.
fn mantissas(values: impl IntoIterator<Item = Decimal>, scale: u32) -> Option<Vec<i64>> {
    values
        .into_iter()
        .map(|mut d| {
            d.rescale(scale);
            i64::try_from(d.mantissa()).ok()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;
    use sha2::{Digest as _, Sha256};

    use super::*;

    const MIN_NS: i64 = 60_000_000_000;

    /// `count` one-minute bars from `start_ns`, at one price scale.
    fn minutes(start_ns: i64, count: usize) -> Vec<OhlcvBar> {
        (0..count)
            .map(|i| {
                let ts = start_ns + i64::try_from(i).unwrap() * MIN_NS;
                OhlcvBar {
                    symbol: Symbol::new("TEST").expect("a valid symbol"),
                    open: price(10_000),
                    high: price(10_100),
                    low: price(9_900),
                    close: price(10_050),
                    volume: Quantity::zero(),
                    ts_open: instant(ts).expect("a representable instant"),
                    ts_close: instant(ts + MIN_NS).expect("a representable instant"),
                    tick_count: 3,
                }
            })
            .collect()
    }

    fn price(mantissa: i128) -> Price {
        Price::new(Decimal::from_i128_with_scale(mantissa, 2)).expect("a positive price")
    }

    #[test]
    fn roundtrip_keeps_every_bar_across_chunks() {
        // Past two chunk boundaries, so the chunk list is not a single element
        // and the concatenation is not the identity by construction.
        let bars = minutes(1_767_225_600 * 1_000_000_000, 2 * CHUNK_BARS + 7);
        let blob = encode(&bars, 0).expect("cacheable bars");
        let chunks = with_archive(&blob, |archived| archived.chunks.len()).expect("an archive");
        assert_eq!(chunks, 3);
        assert_eq!(decode(&blob).expect("an archive").0, bars);
    }

    #[test]
    fn zero_volume_comes_back_as_the_exact_zero() {
        // A bar with no trades carries `Quantity::zero()`; a bar with volume
        // carries the decimal it was written with.
        let mut bars = minutes(1_767_225_600 * 1_000_000_000, 2);
        bars[1].volume = Quantity::new(Decimal::from_i128_with_scale(15_000, 3))
            .expect("a non-negative quantity");
        let blob = encode(&bars, 0).expect("cacheable bars");
        let (decoded, skipped) = decode(&blob).expect("an archive");
        assert_eq!(skipped, 0);
        assert_eq!(decoded[0].volume, Quantity::zero());
        assert_eq!(decoded[0].volume.value().scale(), 0);
        assert_eq!(decoded[1].volume, bars[1].volume);
    }

    #[test]
    fn mixed_price_scales_are_cached_at_the_widest_one() {
        // A quote with eight decimals is ordinary crypto data; the column takes
        // the widest scale and rescales the rest up, which never rounds.
        let mut bars = minutes(1_767_225_600 * 1_000_000_000, 2);
        bars[1].close =
            Price::new(Decimal::from_i128_with_scale(10_055_500, 8)).expect("a positive price");
        let blob = encode(&bars, 0).expect("cacheable bars");
        assert_eq!(decode(&blob).expect("an archive").0, bars);
    }

    #[test]
    fn mixed_volume_scales_round_trip_exactly() {
        let mut bars = minutes(1_767_225_600 * 1_000_000_000, 2);
        bars[0].volume =
            Quantity::new(Decimal::from_i128_with_scale(37, 1)).expect("a non-negative quantity");
        bars[1].volume = Quantity::new(Decimal::from_i128_with_scale(123_456_789, 8))
            .expect("a non-negative quantity");
        let blob = encode(&bars, 0).expect("cacheable bars");
        assert_eq!(decode(&blob).expect("an archive").0, bars);
        // A gap-fill series has no scale to take and every mantissa is zero.
        assert!(
            encode(&minutes(0, 2), 0).is_some(),
            "all-zero volumes are cacheable"
        );
    }

    #[test]
    fn a_mantissa_that_overflows_eight_bytes_is_not_cacheable() {
        // A column entry is an `i64`; a value too wide for it is the one case
        // the entry refuses, and the caller then runs uncached.
        let mut bars = minutes(1_767_225_600 * 1_000_000_000, 2);
        bars[0].open = Price::new(Decimal::from_i128_with_scale(i128::from(i64::MAX) + 1, 0))
            .expect("a positive price");
        assert!(encode(&bars, 0).is_none());
    }

    #[test]
    fn a_chunk_whose_columns_disagree_is_a_miss() {
        // rkyv's byte check validates each vector on its own, so a damaged blob
        // can present columns of different lengths; indexing them together would
        // panic where a miss is correct.
        let bars = minutes(1_767_225_600 * 1_000_000_000, 2);
        let mut archive = BarArchive {
            magic: *MAGIC,
            skipped: 0,
            chunks: vec![BarChunk::of(&bars, 2, 0).unwrap()],
        };
        archive.chunks[0].tick_counts.pop();
        let blob = rkyv::to_bytes::<rkyv::rancor::Error>(&archive).unwrap();
        assert!(decode(&blob).is_none());
    }

    #[test]
    fn a_misaligned_buffer_still_reads() {
        // `Vec<u8>` promises alignment 1; rkyv needs the root's alignment.  The
        // read copies a misaligned buffer into an aligned one rather than calling
        // the entry corrupt.
        let bars = minutes(1_767_225_600 * 1_000_000_000, 4);
        let blob = encode(&bars, 0).expect("cacheable bars");
        let mut shifted = vec![0u8];
        shifted.extend_from_slice(&blob);
        let misaligned = &shifted[1..];
        assert!(
            !(misaligned.as_ptr() as usize)
                .is_multiple_of(std::mem::align_of::<ArchivedBarArchive>())
        );
        assert_eq!(
            decode(misaligned).expect("an archive").0,
            bars,
            "a misaligned blob reads the same bars"
        );
        assert_eq!(
            extent(misaligned),
            Some((
                i64::try_from(bars[0].ts_open.as_nanosecond()).unwrap(),
                i64::try_from(bars[3].ts_close.as_nanosecond()).unwrap()
            ))
        );
    }

    #[test]
    fn a_damaged_blob_is_a_miss_not_a_panic() {
        let bars = minutes(1_767_225_600 * 1_000_000_000, 8);
        let blob = encode(&bars, 0).expect("cacheable bars");
        let half = &blob[..blob.len() / 2];
        assert!(decode(half).is_none());
        let mut flipped = blob.clone();
        let last = flipped.len() - 1;
        flipped[last] ^= 0xff;
        // Whatever the byte check makes of it, the answer is a miss or a decoded
        // entry — never a panic.
        let _ = decode(&flipped);
    }

    #[test]
    fn the_archive_layout_is_pinned() {
        // A digest, not a length: a reordered field or a same-width type swap
        // keeps the size and still changes every entry's meaning.  Fix this test
        // by bumping `MAGIC`'s version byte and `CACHE_EPOCH` together — rkyv's
        // byte check will *not* catch the change, because two layouts of the same
        // shape both validate.
        let bars = minutes(1_767_225_600 * 1_000_000_000, 3);
        let blob = encode(&bars, 0).expect("cacheable bars");
        assert_eq!(
            common_nix_store::hex_digest(&Sha256::digest(&blob).into()),
            "8e8f52ba0daf89b30605ee9d269d8f1dfbfdeb7b023afb3224a04a6e799535b9",
            "archive layout moved: bump MAGIC's version byte and CACHE_EPOCH"
        );
    }

    #[test]
    fn the_skipped_count_survives_a_hit() {
        // A cache hit reports what the cold read would have: the rows the
        // source could not parse.
        let bars = minutes(1_767_225_600 * 1_000_000_000, 2);
        let blob = encode(&bars, 7).expect("cacheable bars");
        assert_eq!(decode(&blob).expect("an archive"), (bars, 7));
    }

    #[test]
    fn extent_is_the_first_open_and_the_last_close() {
        let bars = minutes(1_767_225_600 * 1_000_000_000, 2 * CHUNK_BARS + 7);
        let blob = encode(&bars, 0).expect("cacheable bars");
        let first = bars.first().unwrap();
        let last = bars.last().unwrap();
        assert_eq!(
            extent(&blob),
            Some((
                i64::try_from(first.ts_open.as_nanosecond()).unwrap(),
                i64::try_from(last.ts_close.as_nanosecond()).unwrap()
            ))
        );
    }
}
