use crate::error::PgWireError;
use smol_str::{SmolStr, ToSmolStr, format_smolstr};
use std::fmt::LowerExp;
use std::str::FromStr;

/// extra_float_digits sets the number of digits displayed for floating-point
/// values.
///
/// Valid values [-15, 3], default value: 1
#[derive(Debug)]
pub struct ExtraFloatDigits(pub i8);

impl TryFrom<&str> for ExtraFloatDigits {
    type Error = PgWireError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let value = value
            .parse::<i8>()
            .map_err(|_| PgWireError::InvalidOptionValue(value.to_string()))?;

        if !(-15..=3).contains(&value) {
            Err(PgWireError::InvalidOptionValue(value.to_string()))
        } else {
            Ok(Self(value))
        }
    }
}

impl ExtraFloatDigits {
    const FLT_DIG: i8 = 6;
    const DBL_DIG: i8 = 15;

    /// Format an f64 value according to the configured precision.
    pub fn format_f64(&self, value: f64) -> SmolStr {
        let extra = self.0.clamp(-15, 3);

        // Handle special cases
        if value.is_nan() {
            return "NaN".to_smolstr();
        }
        // strata: Postgres' spelling. pgjdbc's getDouble and JavaScript's parseFloat do not read
        // `inf`.
        if value.is_infinite() {
            return if value.is_sign_positive() {
                "Infinity".to_smolstr()
            } else {
                "-Infinity".to_smolstr()
            };
        }

        // strata: Postgres' float8out. The shortest digits that read back as the value, in
        // exponent form when the exponent is below -4 or at least DBL_DIG (`1e+38`, `182`, not
        // ryu's `1e38` and `182.0`); with extra_float_digits 0 or less, `%.*g`.
        if extra >= 1 {
            return postgres_spelling(&ties_to_even(value, 770), Self::DBL_DIG.into());
        }
        let sig_digits = (Self::DBL_DIG + extra).max(1) as usize;
        postgres_spelling(
            &format_smolstr!("{value:.*e}", sig_digits - 1),
            sig_digits as i32,
        )
    }

    /// Format an f32 value according to the configured precision.
    pub fn format_f32(&self, value: f32) -> SmolStr {
        let extra = self.0.clamp(-15, 3);

        // Handle special cases
        if value.is_nan() {
            return "NaN".to_smolstr();
        }
        // strata: as in format_f64.
        if value.is_infinite() {
            return if value.is_sign_positive() {
                "Infinity".to_smolstr()
            } else {
                "-Infinity".to_smolstr()
            };
        }

        // strata: as in format_f64, with FLT_DIG.
        if extra >= 1 {
            return postgres_spelling(&ties_to_even(value, 120), Self::FLT_DIG.into());
        }
        let sig_digits = (Self::FLT_DIG + extra).max(1) as usize;
        postgres_spelling(
            &format_smolstr!("{value:.*e}", sig_digits - 1),
            sig_digits as i32,
        )
    }
}

/// strata: the shortest digits that read back as `value`, in Rust's `{:e}` form, as Postgres'
/// Ryu picks them: of two as near the value, the even one (`3.7539062` for 3.75390625, where Rust
/// writes `3.7539063`). `exact` is enough digits to write any value exactly.
fn ties_to_even<F: LowerExp + FromStr + PartialEq + Copy>(value: F, exact: usize) -> SmolStr {
    let shortest = format_smolstr!("{value:e}");
    let (mantissa, exp) = shortest.split_once('e').expect("Rust writes {:e} with an exponent");
    let last = mantissa.as_bytes()[mantissa.len() - 1];
    // ASCII digits have their digit's parity.
    if last % 2 == 0 {
        return shortest;
    }
    let lower = format_smolstr!(
        "{}{}e{exp}",
        &mantissa[..mantissa.len() - 1],
        char::from(last - 1)
    );
    if lower.parse::<F>().ok() != Some(value) {
        return shortest;
    }
    // Both read back as the value: a tie when the value is exactly between them, the lower's
    // digits then a 5.
    let written = format!("{value:.exact$e}");
    let (written, written_exp) = written.split_once('e').expect("as above");
    let digits = |m: &str| m.chars().filter(char::is_ascii_digit).collect::<String>();
    let halfway = format!("{}5", digits(&lower[..lower.len() - exp.len() - 1]));
    match written_exp == exp && digits(written).trim_end_matches('0') == halfway {
        true => lower,
        false => shortest,
    }
}

/// strata: `scientific` is Rust's `{:e}` of a finite value (`-1.8200e2`); written as Postgres
/// writes it, with trailing zeros of the digits dropped (as `%g` does): in exponent form
/// (`-1.82e+02`) when the exponent is below -4 or at least `limit`, otherwise positional (`-182`).
/// Zero keeps its sign, as in Postgres (`-0`).
fn postgres_spelling(scientific: &str, limit: i32) -> SmolStr {
    let (mantissa, exp) = scientific
        .split_once('e')
        .expect("Rust writes {:e} with an exponent");
    let exp: i32 = exp.parse().expect("Rust writes a decimal exponent");
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(m) => ("-", m),
        None => ("", mantissa),
    };
    let digits: SmolStr = mantissa.chars().filter(|c| *c != '.').collect();
    let digits = match digits.trim_end_matches('0') {
        "" => "0",
        d => d,
    };
    if digits == "0" {
        return format_smolstr!("{sign}0");
    }
    if exp < -4 || exp >= limit {
        let (first, rest) = digits.split_at(1);
        let point = if rest.is_empty() { "" } else { "." };
        let exp_sign = if exp < 0 { '-' } else { '+' };
        return format_smolstr!("{sign}{first}{point}{rest}e{exp_sign}{:02}", exp.abs());
    }
    if exp < 0 {
        let zeros = "0".repeat((-exp - 1) as usize);
        return format_smolstr!("{sign}0.{zeros}{digits}");
    }
    let whole = exp as usize + 1;
    if digits.len() <= whole {
        let zeros = "0".repeat(whole - digits.len());
        format_smolstr!("{sign}{digits}{zeros}")
    } else {
        let (int, frac) = digits.split_at(whole);
        format_smolstr!("{sign}{int}.{frac}")
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format() {
        let v = std::f64::consts::PI; //3.1415926535897931

        let formatted = &[
            "3",                 // -15
            "3",                 // -14
            "3.1",               // -13
            "3.14",              // -12
            "3.142",             // -11
            "3.1416",            // -10
            "3.14159",           // -9
            "3.141593",          // -8
            "3.1415927",         // -7
            "3.14159265",        // -6
            "3.141592654",       // -5
            "3.1415926536",      // -4
            "3.14159265359",     // -3
            "3.14159265359",     // -2
            "3.1415926535898",   // -1
            "3.14159265358979",  // 0
            "3.141592653589793", // 1
            "3.141592653589793", // 2
            "3.141592653589793", // 3
        ];

        for (i, e) in (-15..=3).enumerate() {
            let extra_float_digit = ExtraFloatDigits(e);
            assert_eq!(extra_float_digit.format_f64(v), formatted[i]);
        }

        assert_eq!(ExtraFloatDigits(0).format_f64(f64::NAN), "NaN");
        assert_eq!(ExtraFloatDigits(0).format_f64(f64::INFINITY), "Infinity");
        assert_eq!(ExtraFloatDigits(0).format_f64(-f64::INFINITY), "-Infinity");

        let v = std::f32::consts::PI; //3.1415926535897931

        let formatted = &[
            "3",         // -15
            "3",         // -14
            "3",         // -13
            "3",         // -12
            "3",         // -11
            "3",         // -10
            "3",         // -9
            "3",         // -8
            "3",         // -7
            "3",         // -6
            "3",         // -5
            "3.1",       // -4
            "3.14",      // -3
            "3.142",     // -2
            "3.1416",    // -1
            "3.14159",   // 0
            "3.1415927", // 1
            "3.1415927", // 2
            "3.1415927", // 3
        ];

        for (i, e) in (-15..=3).enumerate() {
            let extra_float_digit = ExtraFloatDigits(e);
            assert_eq!(extra_float_digit.format_f32(v), formatted[i]);
        }
    }

    // strata: what Postgres 17 prints for each (psql, `v::text`). Drivers and tests compare the
    // text: `182.0` and `1e38` were differences from Postgres for every float result.
    #[test]
    fn test_postgres_spelling() {
        let shortest = ExtraFloatDigits(1);
        for (v, want) in [
            (182.0, "182"),
            (1e38, "1e+38"),
            (0.1, "0.1"),
            (1e-5, "1e-05"),
            (0.0001, "0.0001"),
            (1e15, "1e+15"),
            (123456789012345.0, "123456789012345"),
            (1e14, "100000000000000"),
            (-0.0, "-0"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e+308"),
            (-1.5e-7, "-1.5e-07"),
        ] {
            assert_eq!(shortest.format_f64(v), want, "{v:e}");
        }
        for (v, want) in [
            (1e6_f32, "1e+06"),
            (123456.0, "123456"),
            (f32::MAX, "3.4028235e+38"),
            (0.1, "0.1"),
            (1e-5, "1e-05"),
            (999999.0, "999999"),
            // Halfway between two shortest forms; Postgres 17 takes the even one.
            (3.753_906_2, "3.7539062"),
            (0.400_390_62, "0.40039062"),
            (-0.486_328_12, "-0.48632812"),
            (5.269_531_2, "5.2695312"),
        ] {
            assert_eq!(shortest.format_f32(v), want, "{v:e}");
        }
        let rounded = ExtraFloatDigits(0);
        for (v, want) in [
            (0.1 + 0.2, "0.3"),
            (1e38, "1e+38"),
            (100.0, "100"),
            (123456789012345678.0, "1.23456789012346e+17"),
            (1e-5, "1e-05"),
        ] {
            assert_eq!(rounded.format_f64(v), want, "{v:e}");
        }
        for (v, want) in [
            (1e6_f32, "1e+06"),
            (0.1 + 0.2, "0.3"),
            (1234567.0, "1.23457e+06"),
        ] {
            assert_eq!(rounded.format_f32(v), want, "{v:e}");
        }
    }
}
