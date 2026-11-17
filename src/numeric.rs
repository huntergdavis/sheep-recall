use regex::Regex;
use std::sync::OnceLock;
#[derive(Debug)]
enum FloatError {
    Invalid,
}
fn parse_float(raw: &str) -> Result<f64, FloatError> {
    let converted: String = raw
        .trim()
        .chars()
        .map(|ch| {
            if ch.is_ascii() {
                return ch;
            }
            static DIGIT: OnceLock<Regex> = OnceLock::new();
            let digit = DIGIT
                .get_or_init(|| Regex::new(r"^\p{Nd}$").expect("static decimal category regex"));
            if !digit.is_match(&ch.to_string()) {
                return ch;
            }
            let mut start = ch as u32;
            while start > 0
                && char::from_u32(start - 1).is_some_and(|value| digit.is_match(&value.to_string()))
            {
                start -= 1;
            }
            char::from(b'0' + ((ch as u32 - start) % 10) as u8)
        })
        .collect();
    let raw = converted.as_str();
    if raw.as_bytes().iter().enumerate().any(|(i, b)| {
        *b == b'_'
            && (i == 0
                || i + 1 == raw.len()
                || !raw.as_bytes()[i - 1].is_ascii_digit()
                || !raw.as_bytes()[i + 1].is_ascii_digit())
    }) {
        return Err(FloatError::Invalid);
    }
    let raw = raw.replace('_', "");
    match raw.to_ascii_lowercase().as_str() {
        "nan" | "+nan" | "-nan" => Ok(f64::NAN),
        "inf" | "+inf" | "infinity" | "+infinity" => Ok(f64::INFINITY),
        "-inf" | "-infinity" => Ok(f64::NEG_INFINITY),
        _ => raw.parse().map_err(|_| FloatError::Invalid),
    }
}

pub(crate) fn parse_python_float(raw: &str) -> Option<f64> {
    parse_float(raw).ok()
}
pub(crate) fn parse_python_json_float(raw: &str) -> Result<f64, &'static str> {
    let n = parse_float(raw).map_err(|_| "could not convert string to float")?;
    if !raw.contains(['.', 'e', 'E']) && !n.is_finite() {
        return Err("int too large to convert to float");
    }
    Ok(n)
}
