//! Calendar arithmetic shared by date functions and bond schedules.

use chrono::NaiveDate;
use formualizer_common::{
    DateSystem, ExcelError, date_to_serial_for, try_serial_to_display_date_parts_for,
    validate_excel_serial,
};

/// A whole day on Excel's calendar, including the fictitious 1900-02-29.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::builtins) struct ExcelDay {
    pub(in crate::builtins) year: i32,
    pub(in crate::builtins) month: u32,
    pub(in crate::builtins) day: u32,
}

impl ExcelDay {
    pub(in crate::builtins) fn from_serial(
        system: DateSystem,
        serial: f64,
    ) -> Result<Self, ExcelError> {
        let parts = try_serial_to_display_date_parts_for(system, serial)?;
        // January 0 is display-only. Calendar arithmetic starts on December 31.
        if parts.day == 0 {
            return Ok(Self {
                year: 1899,
                month: 12,
                day: 31,
            });
        }
        Ok(Self {
            year: parts.year,
            month: parts.month,
            day: parts.day,
        })
    }

    pub(in crate::builtins) fn to_serial(self, system: DateSystem) -> Result<f64, ExcelError> {
        // As in DATE, offset from the first of the month on the serial timeline.
        let first =
            NaiveDate::from_ymd_opt(self.year, self.month, 1).ok_or_else(ExcelError::new_num)?;
        let serial = date_to_serial_for(system, &first) + f64::from(self.day - 1);
        validate_excel_serial(system, serial)?;
        Ok(serial)
    }

    pub(in crate::builtins) fn shift_months(self, months: i32, month_end: bool) -> Self {
        let target = i64::from(self.year) * 12 + i64::from(self.month) - 1 + i64::from(months);
        let year = target.div_euclid(12) as i32;
        let month = target.rem_euclid(12) as u32 + 1;
        let last = days_in_month(year, month);
        let day = if month_end { last } else { self.day.min(last) };
        Self { year, month, day }
    }

    // Coupon schedules can extend either side of the valid input serials.
    pub(in crate::builtins) fn days_since(self, start: Self) -> i64 {
        self.day_number() - start.day_number()
    }

    /// Days up to this date, counted from the start of year 1.
    fn day_number(self) -> i64 {
        let years = i64::from(self.year) - 1;
        let leap_days = years / 4 - years / 100 + years / 400 + i64::from(self.year > 1900);
        let month_days: u32 = (1..self.month).map(|m| days_in_month(self.year, m)).sum();
        years * 365 + leap_days + i64::from(month_days + self.day)
    }

    pub(in crate::builtins) fn is_last_of_month(self) -> bool {
        self.day == days_in_month(self.year, self.month)
    }

    pub(in crate::builtins) fn is_last_of_february(self) -> bool {
        self.month == 2 && self.is_last_of_month()
    }
}

/// Whether Excel counts `year` as a leap year. 1900 is one; only the 1900
/// date system has days in it, so this needs no date system.
pub(in crate::builtins) fn is_leap_year(year: i32) -> bool {
    year == 1900 || (year % 4 == 0 && (year % 100 != 0 || year % 400 == 0))
}

pub(in crate::builtins) fn days_in_year(year: i32) -> f64 {
    if is_leap_year(year) { 366.0 } else { 365.0 }
}

pub(in crate::builtins) fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        2 if is_leap_year(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}
