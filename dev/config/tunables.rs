//! Environment reader for `config`'s tunables, compiled only with the `tunables` feature.

use parallel_processor::memory_data_size::MemoryDataSize;
use std::sync::Mutex;
use std::time::Duration;

/// A tunable's type: parsed from an environment variable, and shown in messages and reports.
pub(crate) trait TunableValue: Copy + PartialOrd + 'static {
    fn parse(text: &str) -> Result<Self, String>;
    fn show(&self) -> String;
}

macro_rules! integer_tunable {
    ($($ty:ty),*) => {$(
        impl TunableValue for $ty {
            fn parse(text: &str) -> Result<Self, String> {
                if text == "always" {
                    return Ok(<$ty>::MAX);
                }
                if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
                    return Err("not a decimal integer or `always`".to_string());
                }
                text.parse().map_err(|err| format!("{err}"))
            }
            fn show(&self) -> String {
                self.to_string()
            }
        }
    )*};
}

integer_tunable!(u8, u16, u32, u64, usize);

impl TunableValue for f64 {
    fn parse(text: &str) -> Result<Self, String> {
        text.parse().map_err(|err| format!("{err}"))
    }
    fn show(&self) -> String {
        self.to_string()
    }
}

impl TunableValue for bool {
    fn parse(text: &str) -> Result<Self, String> {
        match text {
            "0" | "false" => Ok(false),
            "1" | "true" => Ok(true),
            _ => Err("not 0, 1, true or false".to_string()),
        }
    }
    fn show(&self) -> String {
        self.to_string()
    }
}

impl TunableValue for MemoryDataSize {
    fn parse(text: &str) -> Result<Self, String> {
        let (digits, factor) = [("GiB", 1u64 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)]
            .iter()
            .find_map(|(suffix, factor)| text.strip_suffix(suffix).map(|d| (d, *factor)))
            .unwrap_or((text, 1));
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err("not a byte count with an optional KiB, MiB or GiB suffix".to_string());
        }
        let value: u64 = digits.parse().map_err(|err| format!("{err}"))?;
        let bytes = value
            .checked_mul(factor)
            .ok_or_else(|| "too large".to_string())?;
        Ok(MemoryDataSize::from_bytes(bytes as usize))
    }
    fn show(&self) -> String {
        format!("{}B", self.as_bytes())
    }
}

impl TunableValue for Duration {
    fn parse(text: &str) -> Result<Self, String> {
        let seconds: f64 = text.parse().map_err(|err| format!("{err}"))?;
        Duration::try_from_secs_f64(seconds).map_err(|err| format!("{err}"))
    }
    fn show(&self) -> String {
        format!("{}s", self.as_secs_f64())
    }
}

/// Variable, value and default of each tunable read from the environment so far.
static OVERRIDES: Mutex<Vec<(String, String, String)>> = Mutex::new(Vec::new());

/// The value of tunable `name`: `default` when the variable is unset. A value that does not parse
/// or lies outside `min..=max` stops the process.
pub(crate) fn read<T: TunableValue>(
    name: &'static str,
    default: T,
    min: Option<T>,
    max: Option<T>,
) -> T {
    let Some(text) = std::env::var_os(name) else {
        return default;
    };
    let text = text.to_string_lossy();
    let bounds = || {
        format!(
            "allowed {}..={}",
            min.map_or(String::new(), |v| v.show()),
            max.map_or(String::new(), |v| v.show())
        )
    };
    let value = match T::parse(&text) {
        Ok(value) => value,
        Err(reason) => panic!("{name}={text}: {reason}; {}", bounds()),
    };
    if min.is_some_and(|min| value < min) || max.is_some_and(|max| value > max) {
        panic!("{name}={text}: out of range; {}", bounds());
    }
    OVERRIDES
        .lock()
        .unwrap()
        .push((name.to_string(), value.show(), default.show()));
    value
}

/// The overrides recorded by [`read`] so far, removed from the record.
pub(crate) fn take_overrides() -> Vec<(String, String, String)> {
    std::mem::take(&mut *OVERRIDES.lock().unwrap())
}

#[cfg(test)]
#[path = "tunables/tests.rs"]
mod tests;
