use std::fmt::Display;

/// The max allowed length for a string column in bytes
const MAX_STRING_LENGTH: usize = 3980;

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
}

impl Display for DataType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataType::Int => write!(f, "Int"),
            DataType::String { max_length } => write!(f, "String({0})", max_length.get()),
        }
    }
}
