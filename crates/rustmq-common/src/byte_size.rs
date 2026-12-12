use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::error::{Result, RustMqError};

/// Human-readable byte capacity supporting both integers and suffixed strings
/// such as `"64KiB"`, `"512MiB"`, `"1GiB"`, `"10MB"`, or `"4096"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(pub u64);

impl ByteSize {
    pub const KIB: u64 = 1024;
    pub const MIB: u64 = 1024 * Self::KIB;
    pub const GIB: u64 = 1024 * Self::MIB;
    pub const TIB: u64 = 1024 * Self::GIB;

    pub const fn as_u64(self) -> u64 {
        self.0
    }

    pub fn as_usize(self) -> Result<usize> {
        usize::try_from(self.0).map_err(|_| {
            RustMqError::Config(format!("byte size {} overflows platform usize", self.0))
        })
    }
}

impl From<u64> for ByteSize {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let v = self.0;
        if v >= Self::GIB && v.is_multiple_of(Self::GIB) {
            write!(f, "{}GiB", v / Self::GIB)
        } else if v >= Self::MIB && v.is_multiple_of(Self::MIB) {
            write!(f, "{}MiB", v / Self::MIB)
        } else if v >= Self::KIB && v.is_multiple_of(Self::KIB) {
            write!(f, "{}KiB", v / Self::KIB)
        } else {
            write!(f, "{v}B")
        }
    }
}

impl FromStr for ByteSize {
    type Err = RustMqError;

    fn from_str(raw: &str) -> Result<Self> {
        let s = raw.trim();
        if s.is_empty() {
            return Err(RustMqError::Config("byte size cannot be empty".into()));
        }

        let split_idx = s
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(s.len());
        let (num_part, unit_part) = s.split_at(split_idx);

        if num_part.is_empty() {
            return Err(RustMqError::Config(format!(
                "invalid byte size '{raw}': missing numeric value"
            )));
        }

        let number: u64 = num_part.parse().map_err(|e| {
            RustMqError::Config(format!("invalid byte size '{raw}': {e}"))
        })?;

        let unit = unit_part.trim().to_ascii_lowercase();
        let multiplier: u64 = match unit.as_str() {
            "" | "b" => 1,
            "k" | "kb" => 1_000,
            "ki" | "kib" => Self::KIB,
            "m" | "mb" => 1_000_000,
            "mi" | "mib" => Self::MIB,
            "g" | "gb" => 1_000_000_000,
            "gi" | "gib" => Self::GIB,
            "t" | "tb" => 1_000_000_000_000,
            "ti" | "tib" => Self::TIB,
            _ => {
                return Err(RustMqError::Config(format!(
                    "invalid byte size unit '{unit_part}' in '{raw}'"
                )));
            }
        };

        let bytes = number.checked_mul(multiplier).ok_or_else(|| {
            RustMqError::Config(format!("byte size '{raw}' overflows u64"))
        })?;
        Ok(Self(bytes))
    }
}

impl Serialize for ByteSize {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct ByteSizeVisitor;

        impl<'de> de::Visitor<'de> for ByteSizeVisitor {
            type Value = ByteSize;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a non-negative integer or byte size string like '1GiB'")
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(ByteSize(v))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                u64::try_from(v)
                    .map(ByteSize)
                    .map_err(|_| E::custom(format!("byte size cannot be negative: {v}")))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                v.parse().map_err(E::custom)
            }
        }

        deserializer.deserialize_any(ByteSizeVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::ByteSize;

    #[test]
    fn parses_binary_and_decimal_units() {
        assert_eq!("4096".parse::<ByteSize>().unwrap().as_u64(), 4096);
        assert_eq!("64KiB".parse::<ByteSize>().unwrap().as_u64(), 64 * 1024);
        assert_eq!(
            "512MiB".parse::<ByteSize>().unwrap().as_u64(),
            512 * 1024 * 1024
        );
        assert_eq!(
            "1GiB".parse::<ByteSize>().unwrap().as_u64(),
            1024 * 1024 * 1024
        );
        assert_eq!("10MB".parse::<ByteSize>().unwrap().as_u64(), 10_000_000);
    }

    #[test]
    fn rejects_invalid_and_overflowing_sizes() {
        assert!("".parse::<ByteSize>().is_err());
        assert!("GiB".parse::<ByteSize>().is_err());
        assert!("10PiB".parse::<ByteSize>().is_err());
        assert!("999999999999TiB".parse::<ByteSize>().is_err());
    }
}
