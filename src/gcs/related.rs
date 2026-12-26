//! `multipart/related` upload bodies: a JSON resource, then the object data.
//!
//! General multipart crates target HTML forms and reject parts without headers,
//! which Go clients send.

use bytes::{Buf, Bytes, BytesMut};
use futures::{Stream, StreamExt, stream};
use memchr::memmem;

use super::error::{Error, Result};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub struct Related<S> {
    body: S,
    buffer: BytesMut,
    /// The boundary; from the first part on with the line break before it.
    delimiter: Vec<u8>,
    /// gcsfs separates lines with `\n`, everybody else with `\r\n`.
    newline: &'static [u8],
}

impl<S, E> Related<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Into<BoxError>,
{
    pub fn new(content_type: &str, body: S) -> Result<Self> {
        let boundary =
            boundary(content_type).ok_or_else(|| Error::invalid("the Content-Type has no boundary"))?;
        let delimiter = format!("--{boundary}").into_bytes();
        Ok(Self { body, buffer: BytesMut::new(), delimiter, newline: b"" })
    }

    /// Reads the first part. `limit` bounds the memory used.
    pub async fn resource(&mut self, limit: usize) -> Result<Bytes> {
        self.headers(limit).await?;
        let delimiter = self.delimiter.clone();
        // Leave the delimiter in place for the next part.
        let json = self.take_until(&delimiter, limit).await?;
        self.buffer = [&delimiter[..], &self.buffer].concat().as_slice().into();
        Ok(json)
    }

    /// Returns the Content-Type of the second part, and its data.
    pub async fn data(
        mut self,
        limit: usize,
    ) -> Result<(Option<String>, impl Stream<Item = Result<Bytes, BoxError>> + Unpin)> {
        let kind = self.headers(limit).await?;
        let stream = stream::unfold(Some(self), |state| async {
            let mut this = state?;
            match this.next_data().await {
                Ok(Some(chunk)) => Some((Ok(chunk), Some(this))),
                Ok(None) => None,
                Err(e) => Some((Err(e), None)),
            }
        });
        Ok((kind, Box::pin(stream)))
    }

    /// Skips to the next part and reads its headers. Returns its Content-Type.
    async fn headers(&mut self, limit: usize) -> Result<Option<String>> {
        let delimiter = self.delimiter.clone();
        self.take_until(&delimiter, limit).await?;
        // The rest of the boundary line is empty, or `--` after the last part.
        let line = self.take_until(b"\n", limit).await?;
        if !line.trim_ascii().is_empty() {
            return Err(Error::invalid("the multipart body needs a metadata and a data part"));
        }
        if self.newline.is_empty() {
            self.newline = if line.ends_with(b"\r") { b"\r\n" } else { b"\n" };
            // The line break before a boundary belongs to it.
            self.delimiter.splice(..0, self.newline.iter().copied());
        }
        let mut kind = None;
        loop {
            let line = self.take_until(self.newline, limit).await?;
            if line.is_empty() {
                return Ok(kind);
            }
            if let Some((name, value)) = std::str::from_utf8(&line).ok().and_then(|l| l.split_once(':'))
                && name.eq_ignore_ascii_case("content-type")
            {
                kind = Some(value.trim().to_owned());
            }
        }
    }

    /// Takes everything before `pattern` and drops the pattern.
    async fn take_until(&mut self, pattern: &[u8], limit: usize) -> Result<Bytes> {
        loop {
            if let Some(at) = memmem::find(&self.buffer, pattern) {
                let found = self.buffer.split_to(at).freeze();
                self.buffer.advance(pattern.len());
                return Ok(found);
            }
            if self.buffer.len() > limit {
                return Err(Error::invalid("the metadata part is too large"));
            }
            match self.body.next().await {
                Some(Ok(chunk)) => self.buffer.extend_from_slice(&chunk),
                Some(Err(e)) => return Err(crate::storage::Error::Body(e.into()).into()),
                None => return Err(Error::invalid("the multipart body ends too early")),
            }
        }
    }

    async fn next_data(&mut self) -> Result<Option<Bytes>, BoxError> {
        loop {
            if let Some(at) = memmem::find(&self.buffer, &self.delimiter) {
                if at == 0 {
                    return Ok(None);
                }
                return Ok(Some(self.buffer.split_to(at).freeze()));
            }
            // The end of the buffer may be the start of a delimiter.
            let safe = (self.buffer.len() + 1).saturating_sub(self.delimiter.len());
            if safe > 0 {
                return Ok(Some(self.buffer.split_to(safe).freeze()));
            }
            match self.body.next().await {
                Some(chunk) => self.buffer.extend_from_slice(&chunk.map_err(Into::into)?),
                None => return Err("the multipart body ends too early".into()),
            }
        }
    }
}

pub fn boundary(content_type: &str) -> Option<String> {
    let (_, parameters) = content_type.split_once(';')?;
    parameters.split(';').find_map(|p| {
        let (name, value) = p.trim().split_once('=')?;
        // gcloud uses single quotes, against the standard.
        let unquoted = ['"', '\''].iter().find_map(|q| value.strip_prefix(*q)?.strip_suffix(*q));
        name.eq_ignore_ascii_case("boundary").then(|| unquoted.unwrap_or(value).to_owned())
    })
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use super::*;

    async fn parse(body: &[u8], chunk: usize) -> Result<(Bytes, Option<String>, Vec<u8>), String> {
        let chunks: Vec<_> =
            body.chunks(chunk).map(|c| Ok::<_, Infallible>(Bytes::copy_from_slice(c))).collect();
        let error = |e: Error| format!("{e:?}");
        let mut related =
            Related::new("multipart/related; boundary=\"b=\"", stream::iter(chunks)).map_err(error)?;
        let json = related.resource(100).await.map_err(error)?;
        let (kind, mut data) = related.data(100).await.map_err(error)?;
        let mut all = Vec::new();
        while let Some(chunk) = data.next().await {
            all.extend_from_slice(&chunk.map_err(|e| e.to_string())?);
        }
        Ok((json, kind, all))
    }

    #[tokio::test]
    async fn any_chunking_gives_the_same_result() {
        // The data contains things that look like the delimiter.
        let data = b"\r\n--b\r\n--b\r\r\n--\r\n";
        let python = [
            b"--b=\r\ncontent-type: application/json\r\n\r\n{}\r\n--b=\r\ncontent-type: text/x\r\n\r\n",
            &data[..],
            b"\r\n--b=--",
        ]
        .concat();
        let go = [
            b"--b=\r\nContent-Type: application/json\r\n\r\n{}\r\n--b=\r\n\r\n",
            &data[..],
            b"\r\n--b=--\r\n",
        ]
        .concat();
        for chunk in 1..python.len() {
            let expected = (Bytes::from("{}"), Some("text/x".to_owned()), data.to_vec());
            assert_eq!(parse(&python, chunk).await.unwrap(), expected, "{chunk}");
            assert_eq!(parse(&go, chunk).await.unwrap(), (expected.0, None, expected.2), "{chunk}");
        }
        let empty = b"--b=\r\n\r\n{}\r\n--b=\r\n\r\n\r\n--b=--";
        assert_eq!(parse(empty, 3).await.unwrap().2, b"");
    }

    #[tokio::test]
    async fn incomplete_bodies_are_errors() {
        let full = b"--b=\r\n\r\n{}\r\n--b=\r\n\r\ndata\r\n--b=--";
        for end in 0..full.len() - 2 {
            assert!(parse(&full[..end], 5).await.is_err(), "{end}");
        }
        assert!(parse(b"--b=\r\n\r\n{}\r\n--b=--\r\n", 5).await.is_err());
        assert!(parse(&[b'x'; 1000], 50).await.is_err());
    }

    #[test]
    fn boundaries() {
        assert_eq!(boundary("multipart/related; boundary=\"=x==\"").as_deref(), Some("=x=="));
        assert_eq!(boundary("multipart/related; charset=x; Boundary=y").as_deref(), Some("y"));
        assert_eq!(boundary("multipart/related; boundary='=y='").as_deref(), Some("=y="));
        assert_eq!(boundary("multipart/related"), None);
    }
}
