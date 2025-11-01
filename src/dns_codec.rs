use hickory_proto::op::Message;
use hickory_proto::serialize::binary::{BinDecodable, BinEncodable};
use std::io;
use std::io::ErrorKind;
use tokio_util::bytes::{BufMut, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

pub struct DNSCodec;

impl Default for DNSCodec {
    fn default() -> Self {
        Self
    }
}

impl Encoder<Message> for DNSCodec {
    type Error = io::Error;

    fn encode(&mut self, item: Message, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let message = item.to_bytes();
        match message {
            Ok(response) => {
                dst.put_slice(&response);
                Ok(())
            }
            Err(error) => Err(io::Error::new(ErrorKind::InvalidData, error)),
        }
    }
}

impl Decoder for DNSCodec {
    type Item = Message;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let len = src.len();
        if len == 0 {
            return Ok(None);
        }

        let payload = src.split_to(len).freeze();

        let message = Message::from_bytes(payload.as_ref());

        match message {
            Ok(request) => Ok(Some(request)),
            Err(error) => Err(io::Error::new(ErrorKind::InvalidData, error)),
        }
    }
}
