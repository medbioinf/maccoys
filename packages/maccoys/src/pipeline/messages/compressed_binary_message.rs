use postcard::{from_bytes, to_allocvec};
use serde::{Deserialize, Serialize};

use crate::pipeline::{errors::message_error::MessageError, messages::is_message::IsMessage};

/// Zstd compression level used for message payloads.
/// Near-max ratio without the steep cost of the top levels (22).
const COMPRESSION_LEVEL: i32 = 19;

/// Message contains the actual message serialized as postcard and zstd compressed
/// for efficient storing and transmission
///
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CompressedBinaryMessage<T>
where
    T: IsMessage,
{
    id: String,
    bytes: Vec<u8>,
    message_type: std::marker::PhantomData<T>,
}

impl<T> CompressedBinaryMessage<T>
where
    T: IsMessage,
{
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn bytes(&self) -> &Vec<u8> {
        &self.bytes
    }

    /// Create a compressed binary message from a message
    ///
    /// # Arguments
    /// * `message` - Message to be compressed and serialized
    ///
    pub fn try_from_message(message: &T) -> Result<Self, MessageError> {
        let bytes = to_allocvec(message).map_err(MessageError::DeSerializationError)?;
        let compressed_bytes = zstd::encode_all(bytes.as_slice(), COMPRESSION_LEVEL)
            .map_err(MessageError::CompressionError)?;
        Ok(CompressedBinaryMessage {
            id: message.get_id(),
            bytes: compressed_bytes,
            message_type: std::marker::PhantomData,
        })
    }

    /// Decompress and deserialize the message into the original message type
    ///
    /// # Returns
    /// * `T` - The original message type
    ///
    pub fn try_into_message(&self) -> Result<T, MessageError> {
        let bytes =
            zstd::decode_all(self.bytes.as_slice()).map_err(MessageError::CompressionError)?;

        from_bytes::<T>(&bytes).map_err(MessageError::DeSerializationError)
    }

    pub fn to_postcard(&self) -> Result<Vec<u8>, MessageError> {
        to_allocvec(self).map_err(MessageError::DeSerializationError)
    }

    pub fn from_postcard(data: &[u8]) -> Result<Self, MessageError> {
        from_bytes::<CompressedBinaryMessage<T>>(data).map_err(MessageError::DeSerializationError)
    }
}
