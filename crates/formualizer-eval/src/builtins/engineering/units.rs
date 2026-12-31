//! Units of `CONVERT` with the names, aliases and prefixes that Excel accepts.

use Group::*;
use Prefixes::{Metric, MetricAndBinary, NoPrefix};

/// Units convert into other units of the same group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Group {
    Mass,
    Length,
    Time,
    Pressure,
    Force,
    Energy,
    Power,
    Magnetism,
    Temperature,
    Volume,
    Area,
    Information,
    Speed,
}

/// The prefixes that a unit name can start with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Prefixes {
    NoPrefix,
    /// `k` for 1000 and so on, raised to this power: 2 for areas and 3 for cubed lengths.
    Metric(i32),
    /// Metric prefixes and `ki` for 1024 and so on.
    MetricAndBinary,
}

const POUND: f64 = 453.59237;
const INCH: f64 = 0.0254;
const FOOT: f64 = 0.3048;
const YARD: f64 = 0.9144;
const MILE: f64 = 1609.344;
const NAUTICAL_MILE: f64 = 1852.0;
const LIGHT_YEAR: f64 = 9_460_730_472_580_800.0;
const POINT: f64 = INCH / 72.0;
const STANDARD_GRAVITY: f64 = 9.80665;
const POUND_FORCE: f64 = POUND / 1000.0 * STANDARD_GRAVITY;
const HORSEPOWER: f64 = 550.0 * FOOT * POUND_FORCE;
const GALLON: f64 = 231.0 * INCH * INCH * INCH;
const UK_GALLON: f64 = 0.00454609;

/// Group, accepted prefixes, size and names. The size counts in the first unit of the group.
const UNITS: &[(Group, Prefixes, f64, &[&str])] = &[
    (Mass, Metric(1), 1.0, &["g"]),
    (Mass, NoPrefix, POUND * STANDARD_GRAVITY / FOOT, &["sg"]),
    (Mass, NoPrefix, POUND, &["lbm"]),
    (Mass, Metric(1), 1.660538782e-24, &["u"]),
    (Mass, NoPrefix, POUND / 16.0, &["ozm"]),
    (Mass, NoPrefix, POUND / 7000.0, &["grain"]),
    (Mass, NoPrefix, POUND * 100.0, &["cwt", "shweight"]),
    (
        Mass,
        NoPrefix,
        POUND * 112.0,
        &["uk_cwt", "lcwt", "hweight"],
    ),
    (Mass, NoPrefix, POUND * 14.0, &["stone"]),
    (Mass, NoPrefix, POUND * 2000.0, &["ton"]),
    (Mass, NoPrefix, POUND * 2240.0, &["uk_ton", "LTON", "brton"]),
    (Length, Metric(1), 1.0, &["m"]),
    (Length, NoPrefix, MILE, &["mi"]),
    (Length, NoPrefix, NAUTICAL_MILE, &["Nmi"]),
    (Length, NoPrefix, INCH, &["in"]),
    (Length, NoPrefix, FOOT, &["ft"]),
    (Length, NoPrefix, YARD, &["yd"]),
    (Length, Metric(1), 1e-10, &["ang"]),
    (Length, NoPrefix, 45.0 * INCH, &["ell"]),
    (Length, Metric(1), LIGHT_YEAR, &["ly"]),
    (
        Length,
        Metric(1),
        30_856_775_812_815_532.0,
        &["parsec", "pc"],
    ),
    (Length, NoPrefix, POINT, &["Picapt", "Pica"]),
    (Length, NoPrefix, INCH / 6.0, &["pica"]),
    (Length, NoPrefix, 5280.0 * 1200.0 / 3937.0, &["survey_mi"]),
    (Time, Metric(1), 1.0, &["sec", "s"]),
    (Time, NoPrefix, 60.0, &["mn", "min"]),
    (Time, NoPrefix, 3600.0, &["hr"]),
    (Time, NoPrefix, 86400.0, &["day", "d"]),
    (Time, NoPrefix, 365.25 * 86400.0, &["yr"]),
    (Pressure, Metric(1), 1.0, &["Pa", "p"]),
    (Pressure, Metric(1), 101325.0, &["atm", "at"]),
    (Pressure, Metric(1), 133.322, &["mmHg"]),
    (Pressure, NoPrefix, POUND_FORCE / (INCH * INCH), &["psi"]),
    (Pressure, NoPrefix, 101325.0 / 760.0, &["Torr"]),
    (Force, Metric(1), 1.0, &["N"]),
    (Force, Metric(1), 1e-5, &["dyn", "dy"]),
    (Force, NoPrefix, POUND_FORCE, &["lbf"]),
    (Force, Metric(1), STANDARD_GRAVITY / 1000.0, &["pond"]),
    (Energy, Metric(1), 1.0, &["J"]),
    (Energy, Metric(1), 1e-7, &["e"]),
    (Energy, Metric(1), 4.184, &["c"]),
    (Energy, Metric(1), 4.1868, &["cal"]),
    (Energy, Metric(1), 1.602176487e-19, &["eV", "ev"]),
    (Energy, NoPrefix, HORSEPOWER * 3600.0, &["HPh", "hh"]),
    (Energy, Metric(1), 3600.0, &["Wh", "wh"]),
    (Energy, NoPrefix, FOOT * POUND_FORCE, &["flb"]),
    (Energy, NoPrefix, 1055.05585262, &["BTU", "btu"]),
    (Power, Metric(1), 1.0, &["W", "w"]),
    (Power, NoPrefix, HORSEPOWER, &["HP", "h"]),
    (Power, NoPrefix, 75.0 * STANDARD_GRAVITY, &["PS"]),
    (Magnetism, Metric(1), 1.0, &["T"]),
    (Magnetism, Metric(1), 1e-4, &["ga"]),
    (Temperature, NoPrefix, 1.0, &["C", "cel"]),
    (Temperature, NoPrefix, 5.0 / 9.0, &["F", "fah"]),
    (Temperature, Metric(1), 1.0, &["K", "kel"]),
    (Temperature, NoPrefix, 5.0 / 9.0, &["Rank"]),
    (Temperature, NoPrefix, 5.0 / 4.0, &["Reau"]),
    (Volume, Metric(3), 1.0, &["m3", "m^3"]),
    (Volume, Metric(1), 1e-3, &["l", "L", "lt"]),
    (Volume, NoPrefix, GALLON / 768.0, &["tsp"]),
    (Volume, NoPrefix, 5e-6, &["tspm"]),
    (Volume, NoPrefix, GALLON / 256.0, &["tbs"]),
    (Volume, NoPrefix, GALLON / 128.0, &["oz"]),
    (Volume, NoPrefix, GALLON / 16.0, &["cup"]),
    (Volume, NoPrefix, GALLON / 8.0, &["pt", "us_pt"]),
    // The only imperial volume that takes a metric prefix in Excel.
    (Volume, Metric(1), UK_GALLON / 8.0, &["uk_pt"]),
    (Volume, NoPrefix, GALLON / 4.0, &["qt"]),
    (Volume, NoPrefix, UK_GALLON / 4.0, &["uk_qt"]),
    (Volume, NoPrefix, GALLON, &["gal"]),
    (Volume, NoPrefix, UK_GALLON, &["uk_gal"]),
    (Volume, Metric(3), 1e-30, &["ang3", "ang^3"]),
    (Volume, NoPrefix, GALLON * 42.0, &["barrel"]),
    (Volume, NoPrefix, 2150.42 * INCH * INCH * INCH, &["bushel"]),
    (Volume, NoPrefix, FOOT * FOOT * FOOT, &["ft3", "ft^3"]),
    (Volume, NoPrefix, INCH * INCH * INCH, &["in3", "in^3"]),
    (
        Volume,
        NoPrefix,
        LIGHT_YEAR * LIGHT_YEAR * LIGHT_YEAR,
        &["ly3", "ly^3"],
    ),
    (Volume, NoPrefix, MILE * MILE * MILE, &["mi3", "mi^3"]),
    (Volume, NoPrefix, YARD * YARD * YARD, &["yd3", "yd^3"]),
    (
        Volume,
        NoPrefix,
        NAUTICAL_MILE * NAUTICAL_MILE * NAUTICAL_MILE,
        &["Nmi3", "Nmi^3"],
    ),
    (
        Volume,
        NoPrefix,
        POINT * POINT * POINT,
        &["Picapt3", "Picapt^3", "Pica3", "Pica^3"],
    ),
    (
        Volume,
        NoPrefix,
        100.0 * FOOT * FOOT * FOOT,
        &["GRT", "regton"],
    ),
    (Volume, NoPrefix, 40.0 * FOOT * FOOT * FOOT, &["MTON"]),
    (Area, Metric(2), 1.0, &["m2", "m^2"]),
    (Area, NoPrefix, 4840.0 * YARD * YARD, &["uk_acre"]),
    (
        Area,
        NoPrefix,
        43560.0 * (1200.0 / 3937.0) * (1200.0 / 3937.0),
        &["us_acre"],
    ),
    (Area, Metric(2), 1e-20, &["ang2", "ang^2"]),
    (Area, Metric(1), 100.0, &["ar"]),
    (Area, NoPrefix, FOOT * FOOT, &["ft2", "ft^2"]),
    (Area, NoPrefix, 10000.0, &["ha"]),
    (Area, NoPrefix, INCH * INCH, &["in2", "in^2"]),
    (Area, NoPrefix, LIGHT_YEAR * LIGHT_YEAR, &["ly2", "ly^2"]),
    (Area, NoPrefix, 2500.0, &["Morgen"]),
    (Area, NoPrefix, MILE * MILE, &["mi2", "mi^2"]),
    (
        Area,
        NoPrefix,
        NAUTICAL_MILE * NAUTICAL_MILE,
        &["Nmi2", "Nmi^2"],
    ),
    (
        Area,
        NoPrefix,
        POINT * POINT,
        &["Picapt2", "Picapt^2", "Pica2", "Pica^2"],
    ),
    (Area, NoPrefix, YARD * YARD, &["yd2", "yd^2"]),
    (Information, MetricAndBinary, 1.0, &["bit"]),
    (Information, MetricAndBinary, 8.0, &["byte"]),
    (Speed, Metric(1), 1.0, &["m/s", "m/sec"]),
    (Speed, Metric(1), 1.0 / 3600.0, &["m/h", "m/hr"]),
    (Speed, NoPrefix, NAUTICAL_MILE / 3600.0, &["kn"]),
    (Speed, NoPrefix, 6080.0 * FOOT / 3600.0, &["admkn"]),
    // Excel takes a metric prefix here too.
    (Speed, Metric(1), MILE / 3600.0, &["mph"]),
];

/// Powers of ten. `da` comes before `d`.
const METRIC_PREFIXES: &[(&str, i32)] = &[
    ("Y", 24),
    ("Z", 21),
    ("E", 18),
    ("P", 15),
    ("T", 12),
    ("G", 9),
    ("M", 6),
    ("k", 3),
    ("h", 2),
    ("da", 1),
    ("e", 1),
    ("d", -1),
    ("c", -2),
    ("m", -3),
    ("u", -6),
    ("n", -9),
    ("p", -12),
    ("f", -15),
    ("a", -18),
    ("z", -21),
    ("y", -24),
];

/// Powers of two.
const BINARY_PREFIXES: &[(&str, i32)] = &[
    ("ki", 10),
    ("Mi", 20),
    ("Gi", 30),
    ("Ti", 40),
    ("Pi", 50),
    ("Ei", 60),
    ("Zi", 70),
    ("Yi", 80),
];

/// What a temperature scale shows at 0 degrees Celsius. All other units start at zero.
fn offset(unit: &str) -> f64 {
    match unit {
        "F" | "fah" => 32.0,
        "K" | "kel" => 273.15,
        "Rank" => 491.67,
        _ => 0.0,
    }
}

struct Unit {
    group: Group,
    size: f64,
    offset: f64,
    /// Factor of the prefix, 1 without one.
    prefix: f64,
}

/// Finds a unit by its whole name.
fn named_unit(name: &str) -> Option<(Unit, Prefixes)> {
    let &(group, prefixes, size, _) = UNITS.iter().find(|unit| unit.3.contains(&name))?;
    let unit = Unit {
        group,
        size,
        offset: offset(name),
        prefix: 1.0,
    };
    Some((unit, prefixes))
}

fn find_unit(name: &str) -> Option<Unit> {
    // A whole name wins: `min` is a minute and `cal` a calorie.
    if let Some((unit, _)) = named_unit(name) {
        return Some(unit);
    }
    for &(prefix, exponent) in METRIC_PREFIXES {
        let Some((unit, prefixes)) = name.strip_prefix(prefix).and_then(named_unit) else {
            continue;
        };
        let power = match prefixes {
            NoPrefix => continue,
            Metric(power) => power,
            MetricAndBinary => 1,
        };
        return Some(Unit {
            prefix: 10_f64.powi(exponent * power),
            ..unit
        });
    }
    for &(prefix, exponent) in BINARY_PREFIXES {
        if let Some((unit, MetricAndBinary)) = name.strip_prefix(prefix).and_then(named_unit) {
            return Some(Unit {
                prefix: 2_f64.powi(exponent),
                ..unit
            });
        }
    }
    None
}

/// Converts `value`, or returns `None` for an unknown unit and for units of different groups.
pub(super) fn convert(value: f64, from: &str, to: &str) -> Option<f64> {
    let source = find_unit(from)?;
    let target = find_unit(to)?;
    if source.group != target.group {
        return None;
    }
    // Only the size differs if both start at the same point, which Kelvin and Rankine do too.
    if (source.offset * source.size - target.offset * target.size).abs() < 1e-9 {
        return Some(value * (source.prefix * source.size / (target.prefix * target.size)));
    }
    let base = (value * source.prefix - source.offset) * source.size;
    Some((base / target.size + target.offset) / target.prefix)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_converts(value: f64, from: &str, to: &str, expected: f64) {
        let actual = convert(value, from, to);
        assert!(
            actual.is_some_and(|actual| (actual - expected).abs() <= 1e-14 * expected.abs()),
            "{value} {from} in {to}: expected {expected}, got {actual:?}"
        );
    }

    /// Excel's results for one of each unit.
    #[test]
    fn units_have_the_size_that_excel_gives_them() {
        for (base, units) in [
            (
                "g",
                &[
                    ("sg", 14593.902937206363),
                    ("lbm", 453.59237),
                    ("u", 1.660538782e-24),
                    ("ozm", 28.349523125),
                    ("grain", 0.06479891),
                    ("cwt", 45359.237),
                    ("uk_cwt", 50802.34544),
                    ("stone", 6350.29318),
                    ("ton", 907184.74),
                    ("uk_ton", 1016046.9088),
                ][..],
            ),
            (
                "m",
                &[
                    ("mi", 1609.344),
                    ("Nmi", 1852.0),
                    ("in", 0.0254),
                    ("ft", 0.3048),
                    ("yd", 0.9144),
                    ("ang", 1e-10),
                    ("ell", 1.143),
                    ("ly", 9460730472580800.0),
                    ("parsec", 3.0856775812815532e16),
                    ("Picapt", 0.0003527777777777778),
                    ("pica", 0.004233333333333334),
                    ("survey_mi", 1609.3472186944373),
                ][..],
            ),
            (
                "s",
                &[
                    ("sec", 1.0),
                    ("mn", 60.0),
                    ("hr", 3600.0),
                    ("day", 86400.0),
                    ("yr", 31_557_600.0),
                ][..],
            ),
            (
                "Pa",
                &[
                    ("atm", 101_325.0),
                    ("mmHg", 133.322),
                    ("psi", 6894.757293168362),
                    ("Torr", 133.32236842105263),
                ][..],
            ),
            (
                "N",
                &[
                    ("dyn", 1e-05),
                    ("lbf", 4.4482216152605005),
                    ("pond", 0.00980665),
                ][..],
            ),
            (
                "J",
                &[
                    ("e", 1e-07),
                    ("c", 4.184),
                    ("cal", 4.1868),
                    ("eV", 1.602176487e-19),
                    ("HPh", 2684519.537696173),
                    ("Wh", 3600.0),
                    ("flb", 1.3558179483314003),
                    ("BTU", 1055.05585262),
                ][..],
            ),
            ("W", &[("HP", 745.6998715822702), ("PS", 735.49875)][..]),
            ("T", &[("ga", 0.0001)][..]),
            (
                "m3",
                &[
                    ("l", 0.001),
                    ("tsp", 4.92892159375e-06),
                    ("tspm", 5e-06),
                    ("tbs", 1.4786764781249999e-05),
                    ("oz", 2.9573529562499998e-05),
                    ("cup", 0.00023658823649999998),
                    ("pt", 0.00047317647299999996),
                    ("uk_pt", 0.00056826125),
                    ("qt", 0.0009463529459999999),
                    ("uk_qt", 0.0011365225),
                    ("gal", 0.0037854117839999997),
                    ("uk_gal", 0.00454609),
                    ("ang3", 1e-30),
                    ("barrel", 0.158987294928),
                    ("bushel", 0.03523907016688),
                    ("ft3", 0.028316846592),
                    ("in3", 1.6387064e-05),
                    ("ly3", 8.467866646237152e47),
                    ("mi3", 4168181825.4405794),
                    ("yd3", 0.764554857984),
                    ("Nmi3", 6_352_182_208.0),
                    ("Picapt3", 4.3903956618655696e-11),
                    ("GRT", 2.8316846592),
                    ("MTON", 1.13267386368),
                ][..],
            ),
            (
                "m2",
                &[
                    ("uk_acre", 4046.8564224),
                    ("us_acre", 4046.8726098742522),
                    ("ang2", 1e-20),
                    ("ar", 100.0),
                    ("ft2", 0.09290304),
                    ("ha", 10000.0),
                    ("in2", 0.00064516),
                    ("ly2", 8.95054210748189e31),
                    ("Morgen", 2500.0),
                    ("mi2", 2589988.110336),
                    ("Nmi2", 3_429_904.0),
                    ("Picapt2", 1.2445216049382715e-07),
                    ("yd2", 0.83612736),
                ][..],
            ),
            ("bit", &[("byte", 8.0)][..]),
            (
                "m/s",
                &[
                    ("m/h", 0.0002777777777777778),
                    ("kn", 0.5144444444444445),
                    ("admkn", 0.5147733333333333),
                    ("mph", 0.44704),
                ][..],
            ),
        ] {
            for &(unit, expected) in units {
                assert_converts(1.0, unit, base, expected);
                assert_converts(expected, base, unit, 1.0);
            }
        }
    }

    #[test]
    fn every_alias_stands_for_one_unit() {
        let mut seen = std::collections::HashSet::new();
        for (_, _, _, names) in UNITS {
            for name in *names {
                assert!(seen.insert(name), "{name} is listed twice");
                assert_converts(2.0, name, names[0], 2.0);
            }
        }
        assert_eq!(seen.len(), 153);
    }

    #[test]
    fn temperatures() {
        for (value, from, to, expected) in [
            (1.0, "C", "K", 274.15),
            (1.0, "F", "K", 255.92777777777775),
            (1.0, "Rank", "K", 0.5555555555555556),
            (1.0, "Reau", "K", 274.4),
            (12.0, "MK", "K", 12_000_000.0),
            (1.0, "kK", "C", 726.85),
            (68.0, "F", "C", 20.0),
            (100.0, "C", "F", 212.0),
            (80.0, "Reau", "C", 100.0),
        ] {
            assert_converts(value, from, to, expected);
        }
        for (value, from) in [
            (32.0, "fah"),
            (273.15, "kel"),
            (491.67, "Rank"),
            (0.0, "Reau"),
        ] {
            assert_eq!(convert(value, from, "cel"), Some(0.0), "{value} {from}");
        }
    }

    #[test]
    fn prefixes() {
        for (value, from, to, expected) in [
            // Excel's results
            (0.05, "Mg", "g", 50_000.0),
            (1.0, "Mly", "m", 9.4607304725808e21),
            (0.05, "MmmHg", "Pa", 6_666_100.0),
            (0.05, "Mdyn", "N", 0.5),
            (0.005, "Mcal", "J", 20_934.0),
            (0.0001, "Mga", "T", 0.01),
            (0.0002, "Mlt", "m3", 0.2),
            (0.0002, "Muk_pt", "m3", 0.11365225),
            (0.0002, "Mang^3", "m3", 2e-16),
            (0.05, "Mm^2", "m2", 5e10),
            (0.05, "Mar", "m2", 5_000_000.0),
            (0.004, "Mmph", "m/s", 1788.16),
            (1.0, "Mbit", "bit", 1_000_000.0),
            (1.0, "mbyte", "bit", 0.008),
            (1.0, "km^2", "m2", 1_000_000.0),
            (1.0, "kWh", "Wh", 1000.0),
            (1.0, "kibyte", "byte", 1024.0),
            // `da` and `e` are both ten, `d` is a tenth
            (1.0, "dam", "m", 10.0),
            (1.0, "em", "m", 10.0),
            (1.0, "dm", "m", 0.1),
            (1.0, "cm3", "m3", 1e-6),
            (1.0, "Yibit", "bit", 1_208_925_819_614_629_174_706_176.0),
        ] {
            assert_converts(value, from, to, expected);
        }
    }

    /// Excel accepts no metric prefix for these.
    #[test]
    fn units_without_prefixes() {
        for unit in [
            "lbm", "ton", "mi", "Nmi", "ft", "pica", "psi", "Torr", "lbf", "HPh", "BTU", "HP",
            "PS", "C", "F", "Rank", "gal", "uk_qt", "oz", "ft3", "ly3", "ha", "ft2", "ly^2", "kn",
            "admkn",
        ] {
            assert_eq!(convert(1.0, &format!("M{unit}"), unit), None, "{unit}");
        }
        for unit in ["m", "g", "J", "K"] {
            assert_eq!(convert(1.0, &format!("ki{unit}"), unit), None, "{unit}");
        }
    }

    #[test]
    fn unknown_names() {
        for name in ["M", "KM", "PA", "Bit", "k", "kk", "kkm", ""] {
            assert_eq!(convert(1.0, name, name), None, "{name}");
        }
    }

    #[test]
    fn units_of_different_groups() {
        for (from, to) in [
            ("oz", "g"),
            ("oz", "ozm"),
            ("m", "s"),
            ("m", "m2"),
            ("C", "J"),
        ] {
            assert_eq!(convert(1.0, from, to), None, "{from} in {to}");
        }
    }
}
