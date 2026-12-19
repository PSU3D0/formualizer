//! The position `XLOOKUP` and `XMATCH` select in match modes -1 and 1.
//!
//! Both functions compare every value in one order, [`Ranked`], and search
//! in one of two ways:
//! - search modes 1 and -1 scan the cells in that direction: the first cell
//!   equal to the lookup value wins, otherwise the closest neighbour, the
//!   first one met among equal neighbours;
//! - search modes 2 and -2 run Excel's binary search: lower midpoint, no
//!   order check, an equal cell met on the way wins, otherwise the boundary.
//!
//! Neither checks that the cells are sorted, as in Excel: a linear scan needs
//! no order, and a binary search over unsorted cells returns whatever cell it
//! lands on. Blank and error cells are not skipped: they rank above every
//! value. The cells past the view, up to the length the reference declares
//! (the trimmed tail of a whole column or row), are blank.

use crate::engine::DateSystem;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use std::cmp::Ordering;

/// What match mode -1 or 1 selects when no cell equals the lookup value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Neighbour {
    /// Match mode 0: no neighbour, only an equal cell.
    Exact,
    /// Match mode -1: the next smaller value.
    NextSmaller,
    /// Match mode 1: the next larger value.
    NextLarger,
}

impl Neighbour {
    /// The neighbour of match mode -1 or 1; `None` for any other mode.
    pub(crate) fn from_match_mode(match_mode: i64) -> Option<Self> {
        match match_mode {
            -1 => Some(Neighbour::NextSmaller),
            1 => Some(Neighbour::NextLarger),
            _ => None,
        }
    }
}

/// The `search_mode` argument of `XLOOKUP` and `XMATCH`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SearchMode {
    /// 1
    FirstToLast,
    /// -1
    LastToFirst,
    /// 2
    BinaryAscending,
    /// -2
    BinaryDescending,
}

impl SearchMode {
    /// The search mode of a `search_mode` argument. Any value other than
    /// -1, 2 or -2 searches first to last (`XLOOKUP` rejects them earlier).
    pub(crate) fn from_code(search_mode: i64) -> Self {
        match search_mode {
            -1 => SearchMode::LastToFirst,
            2 => SearchMode::BinaryAscending,
            -2 => SearchMode::BinaryDescending,
            _ => SearchMode::FirstToLast,
        }
    }
}

/// A value as `XLOOKUP` and `XMATCH` order it in match modes -1 and 1:
/// numbers (dates, times and durations by serial) < text < FALSE < TRUE <
/// errors < blank.
///
/// Text compares in Excel's collation ([`crate::text_collation::compare`]),
/// as `SORT` and `<` do, and is never read as a number: `"10"` < `"2"`.
/// Errors rank by their `ERROR.TYPE` code (`#NULL!` < `#DIV/0!` < ... <
/// `#N/A` < `#SPILL!` < `#CALC!`), as Excel ranks them; the kinds Excel does
/// not have rank after `#CALC!`. A blank cell, and a blank or omitted lookup
/// value, is `Blank`: a blank lookup value equals a blank cell and ranks
/// above every other cell.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Ranked<'v> {
    Number(f64),
    Text(&'v str),
    Boolean(bool),
    Error(u8),
    Blank,
}

impl<'v> Ranked<'v> {
    /// The rank of a searched cell or of a lookup value. A NaN ranks as
    /// `#NUM!`; a value no cell holds (an array, a pending value) as `#VALUE!`.
    pub(crate) fn of(value: &'v LiteralValue, date_system: DateSystem) -> Self {
        let number = |n: f64| {
            if n.is_nan() {
                Ranked::Error(error_rank(ExcelErrorKind::Num))
            } else {
                Ranked::Number(n)
            }
        };
        match value {
            LiteralValue::Number(n) => number(*n),
            LiteralValue::Int(i) => Ranked::Number(*i as f64),
            LiteralValue::Date(_)
            | LiteralValue::DateTime(_)
            | LiteralValue::Time(_)
            | LiteralValue::Duration(_) => value
                .as_serial_number_for(date_system)
                .map_or(Ranked::Error(error_rank(ExcelErrorKind::Value)), number),
            LiteralValue::Text(s) => Ranked::Text(s),
            LiteralValue::Boolean(b) => Ranked::Boolean(*b),
            LiteralValue::Error(e) => Ranked::Error(error_rank(e.kind)),
            LiteralValue::Empty => Ranked::Blank,
            LiteralValue::Array(_) | LiteralValue::Pending => {
                Ranked::Error(error_rank(ExcelErrorKind::Value))
            }
        }
    }

    fn class(&self) -> u8 {
        match self {
            Ranked::Number(_) => 0,
            Ranked::Text(_) => 1,
            Ranked::Boolean(_) => 2,
            Ranked::Error(_) => 3,
            Ranked::Blank => 4,
        }
    }

    /// Class first; then numbers exactly (`-0` = `0`), text by collation
    /// (`"straße"` = `"strasse"`), FALSE < TRUE, errors by code.
    pub(crate) fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            // Never NaN (`of` ranks it as an error), so `partial_cmp` is total.
            (Ranked::Number(a), Ranked::Number(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (Ranked::Text(a), Ranked::Text(b)) => crate::text_collation::compare(a, b),
            (Ranked::Boolean(a), Ranked::Boolean(b)) => a.cmp(b),
            (Ranked::Error(a), Ranked::Error(b)) => a.cmp(b),
            _ => self.class().cmp(&other.class()),
        }
    }
}

/// The rank of an error kind: Excel's `ERROR.TYPE` code (each adjacent pair
/// measured in Excel's `XMATCH`), then the kinds Excel does not have.
fn error_rank(kind: ExcelErrorKind) -> u8 {
    match kind {
        ExcelErrorKind::Null => 1,
        ExcelErrorKind::Div => 2,
        ExcelErrorKind::Value => 3,
        ExcelErrorKind::Ref => 4,
        ExcelErrorKind::Name => 5,
        ExcelErrorKind::Num => 6,
        ExcelErrorKind::Na => 7,
        ExcelErrorKind::Error => 8, // Includes #GETTING_DATA, as in ERROR.TYPE.
        ExcelErrorKind::Spill => 9,
        ExcelErrorKind::Calc => 14,
        ExcelErrorKind::NImpl => 16,
        ExcelErrorKind::Circ => 17,
        ExcelErrorKind::Cancelled => 18,
        _ => 19,
    }
}

/// The 0-based position match mode -1 or 1 selects, or `None` (`#N/A`).
///
/// `cell(i)` reads the `i`-th of the `len` cells of the view. The cells from
/// `len` to `declared_len` are blank and never read: a whole column's
/// trimmed tail.
pub(crate) fn find_next_match(
    len: usize,
    declared_len: usize,
    cell: impl Fn(usize) -> LiteralValue,
    needle: &LiteralValue,
    neighbour: Neighbour,
    search: SearchMode,
    date_system: DateSystem,
) -> Option<usize> {
    let declared_len = declared_len.max(len);
    let needle = Ranked::of(needle, date_system);
    let read = |i: usize| {
        if i < len {
            cell(i)
        } else {
            LiteralValue::Empty
        }
    };
    // The blank tail acts as one blank cell, the first one met: an equal or
    // a neighbour met after it would not replace it.
    let has_tail = declared_len > len;
    match search {
        SearchMode::FirstToLast => {
            let tail = has_tail.then_some(len);
            scan((0..len).chain(tail), read, needle, neighbour, date_system)
        }
        SearchMode::LastToFirst => {
            let tail = has_tail.then(|| declared_len - 1);
            scan(
                tail.into_iter().chain((0..len).rev()),
                read,
                needle,
                neighbour,
                date_system,
            )
        }
        SearchMode::BinaryAscending => {
            binary_search(declared_len, read, needle, neighbour, true, date_system)
        }
        SearchMode::BinaryDescending => {
            binary_search(declared_len, read, needle, neighbour, false, date_system)
        }
    }
}

/// Search modes 1 and -1: the first cell equal to `needle` among
/// `positions`, otherwise the closest neighbour, the first one met among
/// equal neighbours.
fn scan(
    positions: impl Iterator<Item = usize>,
    read: impl Fn(usize) -> LiteralValue,
    needle: Ranked<'_>,
    neighbour: Neighbour,
    date_system: DateSystem,
) -> Option<usize> {
    let mut best: Option<(usize, LiteralValue)> = None;
    for i in positions {
        let value = read(i);
        let rank = Ranked::of(&value, date_system);
        let side = match rank.cmp(&needle) {
            Ordering::Equal => return Some(i),
            Ordering::Less => Neighbour::NextSmaller,
            Ordering::Greater => Neighbour::NextLarger,
        };
        if side != neighbour {
            continue;
        }
        let closer = match &best {
            None => true,
            Some((_, best_value)) => {
                let toward = rank.cmp(&Ranked::of(best_value, date_system));
                match neighbour {
                    Neighbour::NextSmaller => toward == Ordering::Greater,
                    Neighbour::NextLarger => toward == Ordering::Less,
                    Neighbour::Exact => false,
                }
            }
        };
        if closer {
            best = Some((i, value));
        }
    }
    best.map(|(i, _)| i)
}

/// Search modes 2 and -2: Excel's binary search over `0..declared_len`,
/// with exclusive bounds and the lower midpoint. It checks no order. An
/// equal cell met on the way wins, the last one met, even if the search then
/// moves past it; otherwise the boundary, whatever it holds.
fn binary_search(
    declared_len: usize,
    read: impl Fn(usize) -> LiteralValue,
    needle: Ranked<'_>,
    neighbour: Neighbour,
    ascending: bool,
    date_system: DateSystem,
) -> Option<usize> {
    // `lo` and `hi` are exclusive: -1 and `declared_len` stand outside.
    let (mut lo, mut hi) = (-1isize, declared_len as isize);
    let mut hit = None;
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        let value = read(mid as usize);
        let ord = Ranked::of(&value, date_system).cmp(&needle);
        if ord == Ordering::Equal {
            hit = Some(mid as usize);
        }
        // Ascending, `hi` moves down onto cells at or above the lookup value;
        // descending, `lo` moves up onto them.
        if (ord != Ordering::Less) == ascending {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    if hit.is_some() || neighbour == Neighbour::Exact {
        return hit;
    }
    // Ascending: `hi` is the first cell above the value, `lo` the one before.
    // Descending: `lo` is the last cell above it, `hi` the one after.
    let (larger, smaller) = if ascending { (hi, lo) } else { (lo, hi) };
    let pick = match neighbour {
        Neighbour::NextLarger => larger,
        Neighbour::NextSmaller => smaller,
        Neighbour::Exact => return None,
    };
    usize::try_from(pick).ok().filter(|&p| p < declared_len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use formualizer_common::ExcelError;
    use proptest::prelude::*;
    use std::cell::Cell;

    const DS: DateSystem = DateSystem::Excel1900;
    const WHOLE_COLUMN: usize = 1_048_576;

    fn n(v: f64) -> LiteralValue {
        LiteralValue::Number(v)
    }
    fn t(s: &str) -> LiteralValue {
        LiteralValue::Text(s.into())
    }
    fn b(v: bool) -> LiteralValue {
        LiteralValue::Boolean(v)
    }
    fn err(kind: ExcelErrorKind) -> LiteralValue {
        LiteralValue::Error(ExcelError::new(kind))
    }
    const BLANK: LiteralValue = LiteralValue::Empty;

    fn cmp(a: &LiteralValue, b: &LiteralValue) -> Ordering {
        Ranked::of(a, DS).cmp(&Ranked::of(b, DS))
    }

    /// The 1-based position selected among `cells`, followed by blanks up to
    /// `declared` cells.
    fn pos(
        cells: &[LiteralValue],
        declared: usize,
        needle: LiteralValue,
        mode: i64,
        search: i64,
    ) -> Option<usize> {
        find_next_match(
            cells.len(),
            declared,
            |i| cells[i].clone(),
            &needle,
            Neighbour::from_match_mode(mode).unwrap(),
            SearchMode::from_code(search),
            DS,
        )
        .map(|i| i + 1)
    }

    fn at(cells: &[LiteralValue], needle: LiteralValue, mode: i64, search: i64) -> Option<usize> {
        pos(cells, cells.len(), needle, mode, search)
    }

    #[test]
    fn ranks_numbers_text_booleans_errors_then_blank() {
        let ascending = [
            n(-1e300),
            n(1e300),
            t(""),
            t("zz"),
            b(false),
            b(true),
            err(ExcelErrorKind::Null),
            err(ExcelErrorKind::Div),
            err(ExcelErrorKind::Value),
            err(ExcelErrorKind::Ref),
            err(ExcelErrorKind::Name),
            err(ExcelErrorKind::Num),
            err(ExcelErrorKind::Na),
            err(ExcelErrorKind::Spill),
            err(ExcelErrorKind::Calc),
            BLANK,
        ];
        for pair in ascending.windows(2) {
            assert_eq!(cmp(&pair[0], &pair[1]), Ordering::Less, "{pair:?}");
            assert_eq!(cmp(&pair[1], &pair[0]), Ordering::Greater, "{pair:?}");
        }
        assert_eq!(cmp(&BLANK, &BLANK), Ordering::Equal);
        assert_eq!(
            cmp(&err(ExcelErrorKind::Na), &err(ExcelErrorKind::Na)),
            Ordering::Equal
        );
    }

    #[test]
    fn text_compares_in_collation_order_and_is_never_a_number() {
        assert_eq!(cmp(&t("10"), &t("2")), Ordering::Less);
        assert_eq!(cmp(&t("Ban?"), &t("Banana")), Ordering::Less);
        assert_eq!(cmp(&t("a-b"), &t("ab")), Ordering::Greater);
        assert_eq!(cmp(&t("ABC"), &t("abc")), Ordering::Equal);
        assert_eq!(cmp(&t("straße"), &t("strasse")), Ordering::Equal);
        // Numeric text ranks with text, above every number.
        assert_eq!(cmp(&t("1"), &n(10.0)), Ordering::Greater);
        assert_eq!(cmp(&t(""), &n(f64::MAX)), Ordering::Greater);
    }

    #[test]
    fn numbers_compare_exactly_and_temporal_values_by_serial() {
        assert_eq!(cmp(&n(-0.0), &n(0.0)), Ordering::Equal);
        assert_eq!(cmp(&n(1.0), &LiteralValue::Int(1)), Ordering::Equal);
        // One ULP apart stays distinct, as in Excel's XMATCH.
        assert_eq!(cmp(&n(1.0), &n(1.0 + f64::EPSILON)), Ordering::Less);
        assert_eq!(cmp(&n(0.1 + 0.2), &n(0.3)), Ordering::Greater);

        let date = LiteralValue::Date(chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap());
        let serial = date.as_serial_number_for(DS).unwrap();
        assert_eq!(cmp(&date, &n(serial)), Ordering::Equal);
        assert_eq!(cmp(&date, &n(serial + 0.5)), Ordering::Less);
        let noon = LiteralValue::Time(chrono::NaiveTime::from_hms_opt(12, 0, 0).unwrap());
        assert_eq!(cmp(&noon, &n(0.5)), Ordering::Equal);
        let half_day = LiteralValue::Duration(chrono::Duration::hours(12));
        assert_eq!(cmp(&half_day, &n(0.5)), Ordering::Equal);
    }

    #[test]
    fn nan_ranks_as_num_error_and_blank_lookup_value_as_blank() {
        assert_eq!(
            cmp(&n(f64::NAN), &err(ExcelErrorKind::Num)),
            Ordering::Equal
        );
        assert!(matches!(Ranked::of(&BLANK, DS), Ranked::Blank));
        // Empty text is text, not blank.
        assert!(matches!(Ranked::of(&t(""), DS), Ranked::Text("")));
        assert_eq!(cmp(&t(""), &BLANK), Ordering::Less);
    }

    #[test]
    fn linear_scan_ties_take_the_first_cell_met() {
        let cells = [n(1.0), n(2.0), n(2.0), n(3.0)];
        assert_eq!(at(&cells, n(2.0), -1, 1), Some(2));
        assert_eq!(at(&cells, n(2.0), 1, -1), Some(3));
        // Among equal neighbours, the first met: next smaller than 3 in 1, 2, 2, 4, 7.
        let cells = [n(1.0), n(2.0), n(2.0), n(4.0), n(7.0)];
        assert_eq!(at(&cells, n(3.0), -1, 1), Some(2));
        assert_eq!(at(&cells, n(3.0), -1, -1), Some(3));
        let text = [t("a"), t("a"), t("a"), t("c")];
        assert_eq!(at(&text, t("b"), -1, 1), Some(1));
        assert_eq!(at(&text, t("b"), -1, -1), Some(3));
    }

    #[test]
    fn linear_scan_misses_at_both_ends() {
        let cells = [n(1.0), n(2.0), n(3.0)];
        assert_eq!(at(&cells, n(0.5), -1, 1), None);
        assert_eq!(at(&cells, n(3.5), 1, 1), None);
        assert_eq!(at(&cells, n(0.5), -1, -1), None);
        assert_eq!(at(&cells, n(3.5), 1, -1), None);
        assert_eq!(at(&cells, n(0.5), 1, 1), Some(1));
        assert_eq!(at(&cells, n(3.5), -1, 1), Some(3));
    }

    #[test]
    fn linear_scan_needs_no_order_and_ranks_across_types() {
        // Unsorted: XLOOKUP("a-b",{"ac","aa","ab"},..,-1,±1) selects "ab".
        let cells = [t("ac"), t("aa"), t("ab")];
        assert_eq!(at(&cells, t("a-b"), -1, 1), Some(3));
        assert_eq!(at(&cells, t("a-b"), -1, -1), Some(3));
        // Text ranks above every number; FALSE above every text.
        assert_eq!(at(&[n(9.0), t("a"), t("c")], t("b"), -1, 1), Some(2));
        assert_eq!(at(&[n(9.0), t("c")], t("b"), -1, 1), Some(1));
        assert_eq!(at(&[t("2"), t("9")], t("10"), -1, 1), None);
        assert_eq!(at(&[t("z"), b(true)], b(false), -1, 1), Some(1));
        assert_eq!(at(&[n(0.0), n(1.0)], b(true), 1, 1), None);
        let mixed = [n(1.0), n(2.0), n(3.0), t("a"), t("b"), b(true)];
        assert_eq!(at(&mixed, n(10.0), 1, 1), Some(4));
        assert_eq!(at(&mixed, t("zz"), 1, 1), Some(6));
    }

    #[test]
    fn linear_scan_takes_blank_and_error_cells_as_neighbours_above_every_value() {
        // 1, #N/A, blank, 3: the 3 is closer than the error and the blank.
        let cells = [n(1.0), err(ExcelErrorKind::Na), BLANK, n(3.0)];
        assert_eq!(at(&cells, n(2.0), 1, 1), Some(4));
        assert_eq!(at(&cells, n(2.0), -1, 1), Some(1));
        // Nothing above 5 but the error and the blank: the error ranks lower.
        assert_eq!(at(&cells, n(5.0), 1, 1), Some(2));
        assert_eq!(
            at(&[n(1.0), BLANK, err(ExcelErrorKind::Na)], n(5.0), 1, 1),
            Some(3)
        );
        assert_eq!(at(&[n(1.0), BLANK, n(3.0)], n(5.0), 1, -1), Some(2));
        // Error kinds rank by code: #DIV/0! < #N/A.
        let errors = [err(ExcelErrorKind::Na), err(ExcelErrorKind::Div)];
        assert_eq!(at(&errors, n(5.0), 1, 1), Some(2));
        assert_eq!(
            at(&[t("a"), err(ExcelErrorKind::Div), t("c")], t("b"), -1, 1),
            Some(1)
        );
    }

    #[test]
    fn blank_lookup_value_equals_a_blank_cell_and_ranks_above_every_other_cell() {
        let cells = [n(0.0), BLANK, t(""), t("a")];
        assert_eq!(at(&cells, BLANK, 1, 1), Some(2));
        assert_eq!(at(&cells, BLANK, -1, 1), Some(2));
        assert_eq!(at(&cells, t(""), 1, 1), Some(3));
        assert_eq!(at(&cells, n(0.0), -1, 1), Some(1));
        assert_eq!(at(&[n(-1.0), n(1.0)], BLANK, 1, 1), None);
        assert_eq!(at(&[n(-1.0), n(1.0)], BLANK, -1, 1), Some(2));
        assert_eq!(at(&[t("a"), b(true)], BLANK, -1, 1), Some(2));
        // An error is the next smaller value of a blank lookup value.
        let cells = [n(1.0), err(ExcelErrorKind::Na), n(3.0)];
        assert_eq!(at(&cells, BLANK, -1, 1), Some(2));
        assert_eq!(at(&cells, BLANK, 1, 1), None);
    }

    #[test]
    fn reverse_scan_reads_the_last_and_the_first_position() {
        let cells = [n(5.0), n(1.0), n(9.0)];
        assert_eq!(at(&cells, n(9.0), 1, -1), Some(3));
        assert_eq!(at(&cells, n(6.0), -1, -1), Some(1));
        assert_eq!(at(&cells, n(5.0), -1, -1), Some(1));
        assert_eq!(at(&[n(1.0)], n(1.0), -1, -1), Some(1));
        assert_eq!(at(&[], n(1.0), -1, -1), None);
    }

    #[test]
    fn linear_scan_counts_the_declared_blank_tail_as_one_cell() {
        let cells = [n(1.0), n(2.0), n(3.0), n(4.0), n(5.0)];
        // XMATCH(10,A1:A10,1) = 6, XMATCH(10,A:A,1) = 6, reverse = the last cell.
        assert_eq!(pos(&cells, 10, n(10.0), 1, 1), Some(6));
        assert_eq!(pos(&cells, WHOLE_COLUMN, n(10.0), 1, 1), Some(6));
        assert_eq!(pos(&cells, 10, n(10.0), 1, -1), Some(10));
        assert_eq!(
            pos(&cells, WHOLE_COLUMN, n(10.0), 1, -1),
            Some(WHOLE_COLUMN)
        );
        assert_eq!(pos(&cells, 10, n(10.0), -1, -1), Some(5));
        assert_eq!(pos(&cells, 10, BLANK, 1, 1), Some(6));
        assert_eq!(pos(&cells, 10, BLANK, -1, -1), Some(10));
        // An empty view: only the tail.
        assert_eq!(pos(&[], WHOLE_COLUMN, n(5.0), 1, 1), Some(1));
        assert_eq!(pos(&[], WHOLE_COLUMN, n(5.0), -1, 1), None);
    }

    #[test]
    fn binary_search_ties_go_to_the_run_boundary() {
        let run = [n(1.0), n(3.0), n(3.0), n(3.0), n(3.0), n(5.0), n(7.0)];
        assert_eq!(at(&run, n(3.0), 1, 2), Some(2));
        assert_eq!(at(&run, n(4.0), -1, 2), Some(5));
        let down = [n(7.0), n(5.0), n(3.0), n(3.0), n(3.0), n(3.0), n(1.0)];
        assert_eq!(at(&down, n(4.0), -1, -2), Some(3));
        assert_eq!(at(&down, n(4.0), 1, -2), Some(2));
        let text = [t("a"), t("a"), t("a"), t("c")];
        assert_eq!(at(&text, t("b"), -1, 2), Some(3));
        assert_eq!(at(&text, t("b"), -1, -2), Some(1));
        assert_eq!(
            at(&[t("c"), t("a"), t("a"), t("a")], t("b"), -1, -2),
            Some(2)
        );
        let bs = [t("a"), t("b"), t("b"), t("b"), t("c")];
        assert_eq!(at(&bs, t("b"), -1, 2), Some(2));
        let bs_down = [t("c"), t("b"), t("b"), t("b"), t("a")];
        assert_eq!(at(&bs_down, t("b"), 1, -2), Some(4));
        assert_eq!(
            at(&[n(3.0), n(2.0), n(2.0), n(1.0)], n(2.5), -1, -2),
            Some(2)
        );
        assert_eq!(
            at(&[n(1.0), n(2.0), n(2.0), n(3.0)], n(2.5), -1, 2),
            Some(3)
        );
    }

    #[test]
    fn binary_search_misses_at_both_ends() {
        let up = [n(1.0), n(2.0), n(3.0)];
        assert_eq!(at(&up, n(0.0), -1, 2), None);
        assert_eq!(at(&up, n(4.0), 1, 2), None);
        assert_eq!(at(&up, n(0.0), 1, 2), Some(1));
        assert_eq!(at(&up, n(4.0), -1, 2), Some(3));
        let down = [n(3.0), n(2.0), n(1.0)];
        assert_eq!(at(&down, n(0.0), -1, -2), None);
        assert_eq!(at(&down, n(4.0), 1, -2), None);
        assert_eq!(at(&[], n(4.0), 1, 2), None);
    }

    #[test]
    fn binary_search_keeps_an_equal_cell_met_then_passed_and_checks_no_order() {
        // 1, 9, 5, 2, 3: the second midpoint is the 5.
        let cells = [n(1.0), n(9.0), n(5.0), n(2.0), n(3.0)];
        assert_eq!(at(&cells, n(5.0), -1, 2), Some(3));
        assert_eq!(at(&cells, n(5.0), 1, 2), Some(3));
        let cells = [n(3.0), n(2.0), n(5.0), n(9.0), n(1.0)];
        assert_eq!(at(&cells, n(5.0), -1, -2), Some(3));
        assert_eq!(at(&cells, n(5.0), 1, -2), Some(3));
        // A number among text, in no type order.
        let cells = [t("aa"), t("ab"), n(1.0), t("ac")];
        assert_eq!(at(&cells, t("a-b"), -1, 2), Some(3));
        let unsorted = [n(3.0), n(8.0), n(1.0), n(9.0), n(5.0), n(2.0), n(7.0)];
        assert_eq!(at(&unsorted, n(5.0), 1, 2), Some(2));
        assert_eq!(at(&unsorted, n(5.0), -1, 2), Some(1));
    }

    #[test]
    fn binary_search_ranks_blank_and_error_pivots_above_every_value() {
        let blank = [n(1.0), n(2.0), n(3.0), BLANK, n(5.0), n(6.0), n(7.0)];
        assert_eq!(at(&blank, n(6.0), 1, 2), Some(4));
        assert_eq!(at(&blank, n(6.0), -1, 2), Some(3));
        let error = [
            n(1.0),
            n(2.0),
            n(3.0),
            err(ExcelErrorKind::Na),
            n(5.0),
            n(6.0),
            n(7.0),
        ];
        assert_eq!(at(&error, n(2.5), 1, 2), Some(3));
        let cells = [t("a"), err(ExcelErrorKind::Div), t("c")];
        assert_eq!(at(&cells, t("b"), 1, 2), Some(2));
        let cells = [n(3.0), err(ExcelErrorKind::Div), n(1.0)];
        assert_eq!(at(&cells, n(2.5), -1, -2), Some(3));
        assert_eq!(at(&cells, n(2.5), 1, -2), Some(2));
        // A blank lookup value: blank cells are equal, errors below.
        assert_eq!(at(&[n(1.0), BLANK, n(3.0)], BLANK, 1, 2), Some(2));
        assert_eq!(
            at(&[n(1.0), err(ExcelErrorKind::Na), n(3.0)], BLANK, -1, 2),
            Some(3)
        );
        let errors = [err(ExcelErrorKind::Div), err(ExcelErrorKind::Na)];
        assert_eq!(at(&errors, BLANK, -1, 2), Some(2));
    }

    #[test]
    fn binary_search_runs_over_the_declared_length() {
        let up = [n(1.0), n(2.0), n(3.0), n(4.0), n(5.0)];
        assert_eq!(pos(&up, WHOLE_COLUMN, n(10.0), 1, 2), Some(6));
        assert_eq!(pos(&up, WHOLE_COLUMN, n(3.0), 1, 2), Some(3));
        assert_eq!(pos(&up, 10, n(10.0), -1, 2), Some(5));
        assert_eq!(pos(&up, WHOLE_COLUMN, BLANK, 1, 2), Some(6));
        let down = [n(9.0), n(8.0), n(7.0), n(6.0), n(5.0)];
        assert_eq!(pos(&down, WHOLE_COLUMN, n(7.1), 1, -2), Some(WHOLE_COLUMN));
        assert_eq!(pos(&down, WHOLE_COLUMN, n(7.1), -1, -2), None);
        // Whole row with one used cell, and an empty whole column.
        assert_eq!(pos(&[n(5.0)], 16_384, n(10.0), 1, 2), Some(2));
        assert_eq!(pos(&[], WHOLE_COLUMN, n(5.0), 1, 2), Some(1));
    }

    #[test]
    fn binary_search_of_a_whole_column_reads_at_most_21_cells() {
        for needle in [-1.0, 0.0, 1.5, 524_287.0, 1_048_575.0, 2e6] {
            for (mode, search) in [(1, 2), (-1, 2), (1, -2), (-1, -2)] {
                let reads = Cell::new(0usize);
                let ascending = search == 2;
                find_next_match(
                    WHOLE_COLUMN,
                    WHOLE_COLUMN,
                    |i| {
                        reads.set(reads.get() + 1);
                        n(if ascending {
                            i as f64
                        } else {
                            (WHOLE_COLUMN - i) as f64
                        })
                    },
                    &n(needle),
                    Neighbour::from_match_mode(mode).unwrap(),
                    SearchMode::from_code(search),
                    DS,
                );
                assert!(
                    reads.get() <= 21,
                    "{needle} {mode} {search}: {} reads",
                    reads.get()
                );
            }
        }
    }

    fn value() -> impl Strategy<Value = LiteralValue> {
        prop_oneof![
            (0i64..6).prop_map(|i| n(i as f64 / 2.0)),
            (0usize..5).prop_map(|i| t(["a", "B", "b", "a-b", "10"][i])),
            any::<bool>().prop_map(b),
        ]
    }

    proptest! {
        /// On cells sorted in `Ranked` order (no blanks or errors), the
        /// binary search selects a cell of the same value as the linear scan.
        #[test]
        fn binary_and_linear_select_equal_values_on_sorted_cells(
            mut cells in proptest::collection::vec(value(), 0..40),
            needle in value(),
            mode in prop_oneof![Just(-1i64), Just(1i64)],
            ascending in any::<bool>(),
        ) {
            cells.sort_by(|a, b| if ascending { cmp(a, b) } else { cmp(b, a) });
            let linear = at(&cells, needle.clone(), mode, 1);
            let binary = at(&cells, needle, mode, if ascending { 2 } else { -2 });
            match (linear, binary) {
                (Some(l), Some(b)) => prop_assert_eq!(cmp(&cells[l - 1], &cells[b - 1]), Ordering::Equal),
                (l, b) => prop_assert_eq!(l, b),
            }
        }
    }
}
