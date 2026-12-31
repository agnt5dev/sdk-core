use anyhow::anyhow;

use crate::error::{Result as SdkResult, SdkError};

pub(crate) fn append_utf8(
    buffer: &mut String,
    incomplete_utf8: &mut Vec<u8>,
    chunk: &[u8],
) -> SdkResult<()> {
    if incomplete_utf8.is_empty() {
        append_bytes(buffer, incomplete_utf8, chunk)
    } else {
        let mut combined = std::mem::take(incomplete_utf8);
        combined.extend_from_slice(chunk);
        append_bytes(buffer, incomplete_utf8, &combined)
    }
}

fn append_bytes(buffer: &mut String, incomplete_utf8: &mut Vec<u8>, bytes: &[u8]) -> SdkResult<()> {
    match std::str::from_utf8(bytes) {
        Ok(text) => buffer.push_str(text),
        Err(err) if err.error_len().is_none() => {
            let valid_up_to = err.valid_up_to();
            let valid = std::str::from_utf8(&bytes[..valid_up_to])
                .expect("from_utf8 reported this prefix as valid");
            buffer.push_str(valid);
            incomplete_utf8.extend_from_slice(&bytes[valid_up_to..]);
        }
        Err(err) => {
            return Err(SdkError::Other(anyhow!(
                "invalid UTF-8 in SSE stream: {err}"
            )));
        }
    }

    Ok(())
}

/// The first complete event in `buffer` and what follows the blank line that
/// ends it, or `None` until that line arrives.
pub(crate) fn split_event(buffer: &str) -> Option<(&str, &str)> {
    buffer
        .split_once("\n\n")
        .or_else(|| buffer.split_once("\r\n\r\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_ends_at_a_blank_line() {
        for blank in ["\n\n", "\r\n\r\n"] {
            let buffer = format!("data: 日🙂{blank}data: é");
            assert_eq!(split_event(&buffer), Some(("data: 日🙂", "data: é")));
        }
        assert_eq!(split_event("data: 日\n"), None);
    }
}
