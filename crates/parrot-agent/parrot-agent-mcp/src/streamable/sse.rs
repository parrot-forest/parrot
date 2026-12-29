use super::{protocol, McpError, MAX_BODY};
use crate::metering::Owner;

/// A chunk may contain both replies and unsolicited peer calls. Until an
/// event is complete, retain its byte count, not a second copy of its data.
pub(super) struct Accounting<'a> {
    request: &'a Owner,
    split: bool,
    unassigned: usize,
    event: usize,
    trailing_cr: Option<Owner>,
}

impl<'a> Accounting<'a> {
    pub fn new(request: &'a Owner, split: bool) -> Self {
        Self {
            request,
            split,
            unassigned: 0,
            event: 0,
            trailing_cr: None,
        }
    }

    pub fn received(&mut self, n: usize) -> Result<(), McpError> {
        if !self.split {
            return self.request.charge(n, false);
        }
        self.unassigned += n;
        Ok(())
    }

    pub fn advance(&mut self, byte: u8) -> Result<(), McpError> {
        if !self.split {
            return Ok(());
        }
        if let Some(owner) = self.trailing_cr.take() {
            if byte == b'\n' {
                self.unassigned -= 1;
                return owner.charge(1, false);
            }
        }
        self.event += 1;
        Ok(())
    }

    pub fn assign(&mut self, owner: &Owner, first: bool, byte: u8) -> Result<(), McpError> {
        if !self.split {
            return Ok(());
        }
        let n = std::mem::take(&mut self.event);
        self.unassigned -= n;
        if byte == b'\r' {
            self.trailing_cr = Some(owner.clone());
        }
        owner.charge(n, first)
    }

    pub fn finish(&mut self) -> Result<(), McpError> {
        self.request
            .charge(std::mem::take(&mut self.unassigned), false)
    }
}

impl Drop for Accounting<'_> {
    fn drop(&mut self) {
        // Include partial frames on timeout, cancellation or protocol errors.
        if self.unassigned != 0 {
            let _ = self.finish();
        }
    }
}

#[derive(Default)]
pub(super) struct Decoder {
    line: Vec<u8>,
    data: String,
    id: Option<String>,
    skip_lf: bool,
}

pub(super) struct Event {
    pub data: String,
    pub id: Option<String>,
}

impl Decoder {
    // Process at the byte boundary so CRLF and UTF-8 may span transport chunks.
    pub fn push(&mut self, byte: u8) -> Result<Option<Event>, McpError> {
        if std::mem::take(&mut self.skip_lf) && byte == b'\n' {
            return Ok(None);
        }
        if byte != b'\r' && byte != b'\n' {
            if self.data.len() + self.line.len() >= MAX_BODY {
                return Err(protocol("SSE event too large"));
            }
            self.line.push(byte);
            return Ok(None);
        }
        self.skip_lf = byte == b'\r';
        if self.line.is_empty() {
            if self.data.is_empty() && self.id.is_none() {
                return Ok(None);
            }
            self.data.pop();
            return Ok(Some(Event {
                data: std::mem::take(&mut self.data),
                id: self.id.take(),
            }));
        }
        let line = std::str::from_utf8(&self.line).map_err(|_| protocol("invalid SSE encoding"))?;
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "data" => {
                self.data.push_str(value);
                self.data.push('\n');
            }
            "id" if !value.contains('\0') && value.len() <= 1024 => {
                self.id = Some(value.to_owned())
            }
            "id" => return Err(protocol("invalid SSE cursor")),
            _ => {}
        }
        self.line.clear();
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handles_comments_multiline_utf8_mixed_endings_and_incomplete_tail() {
        let mut decoder = Decoder::default();
        let mut events = Vec::new();
        for byte in
            ":ready\r\nid: first\r\ndata: a\ndata:\u{20ac}\r\rid: next\n\ndata: partial".bytes()
        {
            if let Some(event) = decoder.push(byte).unwrap() {
                events.push(event);
            }
        }
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].data, "a\n\u{20ac}");
        assert_eq!(events[0].id.as_deref(), Some("first"));
        assert_eq!(events[1].id.as_deref(), Some("next"));
        assert_eq!(events[1].data, "");
    }
}
