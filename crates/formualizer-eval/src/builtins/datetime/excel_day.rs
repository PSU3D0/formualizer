//! Whole days on Excel's calendar, which in the 1900 date system contains a
//! fictitious 1900-02-29 (serial 60) that `chrono` cannot represent.

use chrono::Datelike;
use formualizer_common::{DateSystem, ExcelError, try_serial_to_date_for};

/// A whole-day serial with its year, month and day on Excel's calendar.
///
/// Serial 60 of the 1900 system is 1900-02-29, not a second 1900-02-28.
/// Days are only comparable within one date system.
#[derive(Debug, Clone, Copy)]
pub(super) struct ExcelDay {
    pub(super) serial: i64,
    pub(super) year: i32,
    pub(super) month: u32,
    pub(super) day: u32,
}

impl ExcelDay {
    pub(super) fn from_serial(system: DateSystem, serial: f64) -> Result<Self, ExcelError> {
        let date = try_serial_to_date_for(system, serial)?;
        let serial = serial.trunc() as i64;
        let day = if system == DateSystem::Excel1900 && serial == 60 {
            29
        } else {
            date.day()
        };
        Ok(Self {
            serial,
            year: date.year(),
            month: date.month(),
            day,
        })
    }

    pub(super) fn is_last_of_month(self) -> bool {
        self.day == days_in_month(self.year, self.month)
    }

    pub(super) fn is_last_of_february(self) -> bool {
        self.month == 2 && self.is_last_of_month()
    }
}

/// Whether Excel counts `year` as a leap year. 1900 is one; only the 1900
/// date system has days in it, so this needs no date system.
pub(super) fn is_leap_year(year: i32) -> bool {
    year == 1900 || (year % 4 == 0 && (year % 100 != 0 || year % 400 == 0))
}

pub(super) fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        2 if is_leap_year(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}
