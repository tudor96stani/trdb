use std::fmt::Display;

/// The max allowed length for a string column in bytes
const MAX_STRING_LENGTH: usize = 3980;

/// Persistence code of [`DataType::Int`]. Stored on disk, so it must never change.
const INT_CODE: i32 = 1;

/// Persistence code of [`DataType::String`]. Stored on disk, so it must never change.
const STRING_CODE: i32 = 2;

/// Error when converting a persisted type code and maximum length back into a [`DataType`]
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum DataTypeCodeError {
    /// The type code does not identify any data type
    #[error("unknown data type code {0}")]
    UnknownCode(i32),
    /// A string type code was supplied without a maximum length
    #[error("string data type code supplied without a maximum length")]
    MissingMaxLength,
    /// An int type code was supplied together with a maximum length
    #[error("int data type code supplied with a maximum length of {0}")]
    UnexpectedMaxLength(i32),
    /// A string type code was supplied with a maximum length outside the allowed range
    #[error("string max length {0} is outside the allowed range 1..={MAX_STRING_LENGTH}")]
    InvalidMaxLength(i32),
}

/// Error when trying to define a string column with a length greater than the max allowed length
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
#[error("string max length {0} is outside the allowed range 1..={MAX_STRING_LENGTH}")]
pub struct MaxLengthError(usize);

/// A type wrapping around `usize` to be used in the `DataType::String` variant, in order to validate and ensure that no string with a length greater than the max allowed one is defined
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct MaxLength(usize);

impl MaxLength {
    /// The largest valid maximum length.
    pub const MAX: MaxLength = MaxLength(MAX_STRING_LENGTH);

    /// Creates a maximum length, returning an error if it is not between 1 and 3980, inclusive.
    pub fn new(length: usize) -> Result<Self, MaxLengthError> {
        if (1..=MAX_STRING_LENGTH).contains(&length) {
            Ok(Self(length))
        } else {
            Err(MaxLengthError(length))
        }
    }

    /// Returns the maximum length in bytes.
    pub fn get(self) -> usize {
        self.0
    }
}

impl TryFrom<usize> for MaxLength {
    type Error = MaxLengthError;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// Available data types for the columns in the tables
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DataType {
    /// Integer type
    Int,
    /// String type, with a defined max size
    String {
        /// The maximum allowed length for this column
        max_length: MaxLength,
    },
}

/// The kind of a data type, without any of its parameters (such as a string's max length).
///
/// Only meant for error reporting, where a value has a type but no declared parameters
/// (for example the `found` side of a type mismatch). Logic and persistence use [`DataType`].
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DataTypeKind {
    /// Integer type
    Int,
    /// String type
    String,
}

impl Display for DataTypeKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataTypeKind::Int => write!(f, "Int"),
            DataTypeKind::String => write!(f, "String"),
        }
    }
}

impl DataType {
    /// Returns the kind of this data type, ignoring its parameters.
    pub fn kind(&self) -> DataTypeKind {
        match self {
            DataType::Int => DataTypeKind::Int,
            DataType::String { .. } => DataTypeKind::String,
        }
    }

    /// Creates a string type with the given maximum length,
    /// returning an error if it is not between 1 and 3980, inclusive.
    pub fn string(max_length: usize) -> Result<Self, MaxLengthError> {
        Ok(DataType::String {
            max_length: MaxLength::new(max_length)?,
        })
    }

    /// Creates a string type with the largest allowed maximum length.
    pub fn max_string() -> Self {
        DataType::String {
            max_length: MaxLength::MAX,
        }
    }

    /// Returns the persistence code of this type, together with its maximum length for strings.
    ///
    /// `Int` is `(1, None)` and `String` is `(2, Some(max_length))`.
    pub fn to_code(&self) -> (i32, Option<i32>) {
        match self {
            DataType::Int => (INT_CODE, None),
            // The max length is at most MAX_STRING_LENGTH (3980), so it always fits in an i32
            DataType::String { max_length } => (STRING_CODE, Some(max_length.get() as i32)),
        }
    }

    /// Rebuilds a type from its persistence code and maximum length, as produced by [`DataType::to_code`].
    ///
    /// Returns an error for an unknown code, a string code without a maximum length or with one
    /// outside 1..=3980, and an int code with a maximum length.
    pub fn from_code(code: i32, max_length: Option<i32>) -> Result<Self, DataTypeCodeError> {
        match (code, max_length) {
            (INT_CODE, None) => Ok(DataType::Int),
            (INT_CODE, Some(length)) => Err(DataTypeCodeError::UnexpectedMaxLength(length)),
            (STRING_CODE, None) => Err(DataTypeCodeError::MissingMaxLength),
            (STRING_CODE, Some(length)) => usize::try_from(length)
                .ok()
                .and_then(|length| DataType::string(length).ok())
                .ok_or(DataTypeCodeError::InvalidMaxLength(length)),
            (unknown, _) => Err(DataTypeCodeError::UnknownCode(unknown)),
        }
    }
}

impl Display for DataType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataType::Int => write!(f, "Int"),
            DataType::String { max_length } => write!(f, "String({0})", max_length.get()),
        }
    }
}

#[cfg(test)]
mod test_cases {
    use super::*;

    // TC-TYPE-001 — Round-trip data types through their persistence codes
    #[test]
    fn tc_type_001_int_round_trip() {
        assert_eq!(DataType::Int.to_code(), (1, None));
        assert_eq!(DataType::from_code(1, None), Ok(DataType::Int));
    }

    // TC-TYPE-001 — Round-trip data types through their persistence codes
    #[test]
    fn tc_type_001_string_round_trip() {
        for length in [1, 50, MAX_STRING_LENGTH] {
            let data_type = DataType::string(length).unwrap();
            let (code, max_length) = data_type.to_code();
            assert_eq!((code, max_length), (2, Some(length as i32)));
            assert_eq!(DataType::from_code(code, max_length), Ok(data_type));
        }
    }

    // TC-TYPE-002 — Reject invalid persistence codes
    #[test]
    fn tc_type_002_unknown_code() {
        for code in [0, 3, -1] {
            assert_eq!(
                DataType::from_code(code, None),
                Err(DataTypeCodeError::UnknownCode(code))
            );
            assert_eq!(
                DataType::from_code(code, Some(10)),
                Err(DataTypeCodeError::UnknownCode(code))
            );
        }
    }

    // TC-TYPE-002 — Reject invalid persistence codes
    #[test]
    fn tc_type_002_missing_max_length() {
        assert_eq!(
            DataType::from_code(2, None),
            Err(DataTypeCodeError::MissingMaxLength)
        );
    }

    // TC-TYPE-002 — Reject invalid persistence codes
    #[test]
    fn tc_type_002_invalid_max_length() {
        for length in [0, -1, MAX_STRING_LENGTH as i32 + 1] {
            assert_eq!(
                DataType::from_code(2, Some(length)),
                Err(DataTypeCodeError::InvalidMaxLength(length))
            );
        }
    }

    // TC-TYPE-002 — Reject invalid persistence codes
    #[test]
    fn tc_type_002_unexpected_max_length() {
        assert_eq!(
            DataType::from_code(1, Some(50)),
            Err(DataTypeCodeError::UnexpectedMaxLength(50))
        );
    }
}
