use std::io::Seek;

use bytes::{Bytes, BytesMut};

use crate::fs::MappedFile;

pub enum TargetWriter {
    File(std::io::BufWriter<std::fs::File>),
    Bytes(bytes::buf::Writer<BytesMut>),
    BoundedBytes {
        writer: bytes::buf::Writer<BytesMut>,
        limit: usize,
    },
    SpillableBytes {
        writer: bytes::buf::Writer<BytesMut>,
        limit: usize,
        file: Option<std::io::BufWriter<std::fs::File>>,
    },
}

impl TargetWriter {
    pub fn try_freeze(self) -> anyhow::Result<Bytes, std::io::Error> {
        match self {
            Self::File(file) => match file.into_inner() {
                Ok(mut file) => {
                    file.seek(std::io::SeekFrom::Start(0))?;
                    MappedFile::from_existing_file(file).map(Bytes::from_owner)
                }
                Err(e) => Err(e.into_error()),
            },
            Self::Bytes(data) => Ok(data.into_inner().freeze()),
            Self::BoundedBytes { writer, .. } => Ok(writer.into_inner().freeze()),
            Self::SpillableBytes { writer, .. } => Ok(writer.into_inner().freeze()),
        }
    }
}

impl std::io::Write for TargetWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::File(writer) => writer.write(buf),
            Self::Bytes(writer) => writer.write(buf),
            Self::BoundedBytes { writer, limit } => {
                let remaining = limit.saturating_sub(writer.get_ref().len());
                if buf.len() > remaining {
                    return Err(std::io::Error::other(
                        "archive exceeds in-memory size limit",
                    ));
                }
                writer.write(buf)
            }
            Self::SpillableBytes {
                writer,
                limit,
                file,
            } => {
                if buf.len() <= limit.saturating_sub(writer.get_ref().len()) {
                    return writer.write(buf);
                }
                let mut file = file
                    .take()
                    .ok_or_else(|| std::io::Error::other("archive spill file unavailable"))?;
                file.write_all(writer.get_ref())?;
                file.write_all(buf)?;
                *self = Self::File(file);
                Ok(buf.len())
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::File(writer) => writer.flush(),
            Self::Bytes(writer) => writer.flush(),
            Self::BoundedBytes { writer, .. } => writer.flush(),
            Self::SpillableBytes { writer, .. } => writer.flush(),
        }
    }
}
