//! The tick cache payload: two `i64` columns in one flat file, read through a
//! mapping.
//!
//! [`crate::tick_column`] says why a tick series is two columns rather than a
//! `Vec<Tick>`.  This module is where those columns live between runs: one store
//! path per source digest, mapped by every reader.
//!
//! # Why not rkyv
//!
//! The bar archive is a rkyv archive, and this one deliberately is not.
//! rkyv stores integers through its own endian-tagged
//! wrappers, so an archived column reads as a slice of wrappers and every access
//! has to convert, which is fine for the bar archive, whose reader decodes into
//! bars anyway.  Here the point is a mapping whose bytes *are* the columns: a
//! detector reads `&[i64]`, and a tick costs one bounds check.
//!
//! # Layout
//!
//! All integers little-endian; a store is not shared across architectures here.
//! A layout change moves [`MAGIC`]'s version byte *and* `CACHE_EPOCH`.
//!
//! ```text
//! 0   ..  8   MAGIC                       b"TDTICKS\x01"
//! 8   .. 16   skipped                     u64
//! 16  .. 20   price_scale                 u32
//! 20  .. 24   symbol_len                  u32
//! 24  .. 32   len                         u64
//! 32  .. 32+symbol_len   symbol            UTF-8, empty when the series has none
//! pad ..      timestamps   len x i64
//! pad ..      prices       len x i64
//! ```
//!
//! The columns are padded to an eight-byte boundary, so both are `i64`-aligned
//! inside a mapping (a store path starts page-aligned).
//!
//! A mapping outlives its path: a store path is never rewritten, so a collector
//! that removes the directory entry only unlinks it.  That is what lets
//! [`MappedTicks`] hand out slices that live as long as the mapping instead of a
//! copy.

use std::mem::MaybeUninit;

use common_nix_store::Mapping;
use rayon::prelude::*;

use crate::{
    tick::Symbol,
    tick_column::{TickColumns, TickSlice},
};

/// The first eight bytes of every entry this module writes, version-tagged.
///
/// The version byte moves with the layout — a width, a column, a header field —
/// and it must move together with [`crate::program_id::CACHE_EPOCH`]: rkyv's and
/// a hand-rolled reader's alike accept an older layout silently, so this byte
/// plus [`the_layout_is_pinned`](self) is what notices.
pub const MAGIC: &[u8; 8] = b"TDTICKS\x01";

/// Bytes before the symbol: magic, skipped, scale, symbol length, tick count.
const HEADER: usize = 32;

/// One entry, parsed: where its pieces sit in the bytes.
struct Layout {
    skipped: u64,
    price_scale: u32,
    symbol: Option<Symbol>,
    len: usize,
    timestamps_at: usize,
    prices_at: usize,
}

/// Serialize `columns` into an entry blob.
///
/// `None` when the symbol is longer than the header can describe.
pub fn encode(columns: &TickColumns, skipped: u64) -> Option<Vec<u8>> {
    let symbol = columns
        .symbol()
        .map_or_else(String::new, |s| s.as_str().to_owned());
    let symbol_len = u32::try_from(symbol.len()).ok()?;
    let len = columns.len();
    let columns_at = align_eight(HEADER + symbol.len());
    let body = len
        .checked_mul(16)
        .and_then(|bytes| columns_at.checked_add(bytes))?;
    let mut bytes = Vec::with_capacity(body);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&skipped.to_le_bytes());
    bytes.extend_from_slice(&columns.price_scale().to_le_bytes());
    bytes.extend_from_slice(&symbol_len.to_le_bytes());
    bytes.extend_from_slice(&u64::try_from(len).ok()?.to_le_bytes());
    bytes.extend_from_slice(symbol.as_bytes());
    bytes.resize(columns_at, 0);
    {
        let spare = bytes.spare_capacity_mut();
        let column_bytes = len.checked_mul(8)?;
        let (timestamps, prices) = spare.split_at_mut(column_bytes);
        write_column(
            &mut timestamps[..column_bytes],
            columns.as_slice().timestamps(),
        );
        write_column(&mut prices[..column_bytes], columns.as_slice().mantissas());
    }
    // SAFETY: the header and any alignment padding are initialized above, and
    // `write_column` filled every byte of both `len * 8`-byte column ranges in
    // the spare capacity before setting the length to the exact body size.
    #[allow(
        unsafe_code,
        reason = "both columns fill the spare capacity exactly before the length is set"
    )]
    unsafe {
        bytes.set_len(body);
    }
    Some(bytes)
}

/// Fill `out` with the little-endian bytes of `values`, one eight-byte slot per
/// value.
fn write_column(out: &mut [MaybeUninit<u8>], values: &[i64]) {
    fn write_one(chunk: &mut [MaybeUninit<u8>], value: i64) {
        for (slot, byte) in chunk.iter_mut().zip(value.to_le_bytes()) {
            slot.write(byte);
        }
    }
    if values.len() < (1 << 16) {
        out.chunks_mut(8)
            .zip(values)
            .for_each(|(chunk, value)| write_one(chunk, *value));
        return;
    }
    out.par_chunks_mut(8)
        .zip(values.par_iter())
        .for_each(|(chunk, value)| write_one(chunk, *value));
}

/// Decode a blob into owned columns plus the load's malformed-row count.
///
/// The load path maps instead; this is the test-only reader.  It reads the two
/// columns byte by byte rather than reinterpreting them, because a `Vec<u8>`
/// makes no alignment promise and [`Layout::slice`] requires one.
#[cfg(test)]
pub fn decode(blob: &[u8]) -> Option<(TickColumns, u64)> {
    let layout = Layout::parse(blob)?;
    let column = |at: usize| -> Option<Vec<i64>> {
        blob.get(at..at + layout.len.checked_mul(8)?)?
            .as_chunks::<8>()
            .0
            .iter()
            .map(|word| Some(i64::from_le_bytes(*word)))
            .collect()
    };
    Some((
        TickColumns::from_parts(
            column(layout.timestamps_at)?,
            column(layout.prices_at)?,
            layout.price_scale,
            layout.symbol.clone(),
        ),
        layout.skipped,
    ))
}

impl Layout {
    /// Parse and bounds-check the header of `bytes`.
    fn parse(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < HEADER || &bytes[..8] != MAGIC {
            return None;
        }
        let number = |at: usize, len: usize| bytes.get(at..at + len);
        let skipped = u64::from_le_bytes(number(8, 8)?.try_into().ok()?);
        let price_scale = u32::from_le_bytes(number(16, 4)?.try_into().ok()?);
        // `Decimal` holds 28 places and panics on more, so a header naming a
        // wider scale is a blob this module did not write: a miss, not a panic.
        if price_scale > rust_decimal::Decimal::MAX_SCALE {
            return None;
        }
        let symbol_len =
            usize::try_from(u32::from_le_bytes(number(20, 4)?.try_into().ok()?)).ok()?;
        let len = usize::try_from(u64::from_le_bytes(number(24, 8)?.try_into().ok()?)).ok()?;
        let symbol = match std::str::from_utf8(number(HEADER, symbol_len)?).ok()? {
            "" => None,
            name => Some(Symbol::new(name).ok()?),
        };
        let timestamps_at = align_eight(HEADER + symbol_len);
        let prices_at = timestamps_at.checked_add(len.checked_mul(8)?)?;
        let end = prices_at.checked_add(len.checked_mul(8)?)?;
        if end > bytes.len() {
            return None;
        }
        Some(Self {
            skipped,
            price_scale,
            symbol,
            len,
            timestamps_at,
            prices_at,
        })
    }

    /// The columns of a blob this layout describes.
    ///
    /// `parse` bounded both ranges, so this cannot fail.  The caller must be a
    /// mapping: the raw-pointer read below needs the eight-byte alignment a
    /// page-aligned map gives and a `Vec<u8>` does not promise.
    #[allow(
        unsafe_code,
        reason = "the ranges are bounds-checked in `parse`, both offsets are rounded up to eight \
                  bytes inside a page-aligned mapping, and `i64` has no invalid bit pattern"
    )]
    fn slice<'a>(&'a self, bytes: &'a [u8]) -> TickSlice<'a> {
        #[expect(
            clippy::cast_ptr_alignment,
            reason = "the layout pads both column offsets to eight bytes"
        )]
        let timestamps = unsafe {
            std::slice::from_raw_parts(
                bytes.as_ptr().add(self.timestamps_at).cast::<i64>(),
                self.len,
            )
        };
        #[expect(
            clippy::cast_ptr_alignment,
            reason = "the layout pads both column offsets to eight bytes"
        )]
        let prices = unsafe {
            std::slice::from_raw_parts(bytes.as_ptr().add(self.prices_at).cast::<i64>(), self.len)
        };
        TickSlice::from_parts(timestamps, prices, self.price_scale, self.symbol.as_ref())
    }
}

/// Round `bytes` up to the next eight-byte boundary.
const fn align_eight(bytes: usize) -> usize {
    (bytes + 7) & !7
}

/// A store entry mapped and validated, ready to hand out as a [`TickSlice`].
///
/// Holds the mapping, so the slices it hands out borrow it rather than copying
/// the columns: a reader that maps this entry allocates one symbol and nothing
/// else.
pub struct MappedTicks {
    mapping: Mapping,
    /// The parsed header: offsets into `mapping` plus the scalar fields.
    layout: Layout,
}

impl std::fmt::Debug for MappedTicks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MappedTicks")
            .field("len", &self.layout.len)
            .field("price_scale", &self.layout.price_scale)
            .field("skipped", &self.layout.skipped)
            .finish_non_exhaustive()
    }
}

impl MappedTicks {
    /// Read `mapping` as an entry, or `None` when it is not one this module wrote.
    pub(crate) fn new(mapping: Mapping) -> Option<Self> {
        let layout = Layout::parse(mapping.as_slice())?;
        Some(Self { mapping, layout })
    }

    /// The columns of the mapping.
    pub(crate) fn slice(&self) -> TickSlice<'_> {
        self.layout.slice(self.mapping.as_slice())
    }

    /// Malformed rows the load that wrote this entry skipped.
    pub(crate) const fn skipped(&self) -> u64 {
        self.layout.skipped
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::{MAGIC, align_eight, decode, encode};
    use crate::{tick::Symbol, tick_column::TickColumns};

    fn columns() -> TickColumns {
        TickColumns::from_rows(
            [(10, dec!(25_912.9)), (20, dec!(25_912.955))],
            Some(Symbol::new("DEU.IDX-EUR").expect("a valid symbol")),
        )
        .expect("rows fit")
    }

    #[test]
    fn an_entry_round_trips_through_the_flat_layout() {
        let blob = encode(&columns(), 7).expect("encodes");
        assert_eq!(&blob[..8], MAGIC);
        let (decoded, skipped) = decode(&blob).expect("decodes");
        assert_eq!(skipped, 7);
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded.price_scale(), 3);
        assert_eq!(
            decoded.symbol().map(ToString::to_string).as_deref(),
            Some("DEU.IDX-EUR")
        );
        assert_eq!(decoded.as_slice().mantissa(0), 25_912_900);
        assert_eq!(decoded.as_slice().mantissa(1), 25_912_955);
    }

    #[test]
    fn a_large_entry_round_trips_through_the_parallel_fill() {
        let count = (1 << 16) + 7;
        let timestamps: Vec<i64> = (0..count)
            .map(|i| i64::try_from(i).unwrap() * 1_000_000)
            .collect();
        let mantissas: Vec<i64> = (0..count)
            .map(|i| 10_000 + i64::try_from(i).unwrap())
            .collect();
        let symbol = Symbol::new("BIG").expect("a valid symbol");
        let columns =
            TickColumns::from_parts(timestamps.clone(), mantissas.clone(), 2, Some(symbol));
        let blob = encode(&columns, 5).expect("encodes");
        let (decoded, skipped) = decode(&blob).expect("decodes");
        assert_eq!(skipped, 5);
        assert_eq!(decoded.len(), count);
        assert_eq!(decoded.as_slice().timestamps(), timestamps.as_slice());
        assert_eq!(decoded.as_slice().mantissas(), mantissas.as_slice());
        assert_eq!(decoded.price_scale(), 2);
    }

    #[test]
    fn a_truncated_entry_is_a_miss() {
        let blob = encode(&columns(), 0).expect("encodes");
        assert!(decode(&blob[..blob.len() - 1]).is_none());
        assert!(decode(&blob[..16]).is_none());
        assert!(decode(b"").is_none());
    }

    #[test]
    fn a_scale_decimal_cannot_express_is_a_miss() {
        // `Decimal` panics above 28 places, so a header naming one is a blob this
        // module did not write; reading it must be a miss, not a panic.
        let mut blob = encode(&columns(), 0).expect("encodes");
        blob[16..20].copy_from_slice(&40u32.to_le_bytes());
        assert!(decode(&blob).is_none());
    }

    #[test]
    fn another_form_is_a_miss() {
        let mut blob = encode(&columns(), 0).expect("encodes");
        blob[7] = b'9';
        assert!(decode(&blob).is_none());
    }

    #[test]
    fn an_entry_without_a_symbol_decodes_with_none() {
        let columns = TickColumns::from_rows([(1, dec!(2))], None).expect("rows fit");
        let (decoded, _) = decode(&encode(&columns, 0).expect("encodes")).expect("decodes");
        assert!(decoded.symbol().is_none());
    }

    #[test]
    fn columns_are_aligned_inside_the_entry() {
        // The symbol length decides the padding; both parities must land the
        // timestamp column on an eight-byte boundary.
        for name in ["A", "AB", "ABCDEFG", "ABCDEFGH", ""] {
            let symbol = (!name.is_empty()).then(|| Symbol::new(name).expect("a valid symbol"));
            let columns = TickColumns::from_rows([(1, dec!(2))], symbol).expect("rows fit");
            let blob = encode(&columns, 0).expect("encodes");
            let (decoded, _) = decode(&blob).expect("decodes");
            assert_eq!(decoded.len(), 1);
        }
    }

    #[test]
    fn the_layout_is_pinned() {
        // A field order, a width or a header byte that moved without a version
        // bump shows up here first: the header bytes and the total size are the
        // format.
        let blob = encode(&columns(), 0).expect("encodes");
        assert_eq!(&blob[..8], b"TDTICKS\x01");
        assert_eq!(u32::from_le_bytes(blob[16..20].try_into().unwrap()), 3);
        assert_eq!(u32::from_le_bytes(blob[20..24].try_into().unwrap()), 11);
        assert_eq!(u64::from_le_bytes(blob[24..32].try_into().unwrap()), 2);
        assert_eq!(blob.len() % 8, 0);
        assert_eq!(blob.len(), align_eight(32 + 11) + 16 * 2);
    }
}
