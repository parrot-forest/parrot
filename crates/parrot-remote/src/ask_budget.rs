// SPDX-License-Identifier: AGPL-3.0-only
//! Opt-in ASK and TELL trailer. Routing and trace prefixes are unchanged.
use crate::frame::{flags, frame_type, Frame, FrameError};
use bytes::{BufMut, BytesMut};
use std::time::Duration;
use tokio::time::Instant;

pub(crate) const WIDTH: usize = 4;

fn invalid(frame: &Frame) -> FrameError {
    FrameError::UnsupportedFlags {
        flags: frame.header.flags,
    }
}

fn millis(frame: &Frame) -> Option<u32> {
    let end = frame.payload.last_chunk::<WIDTH>()?;
    Some(u32::from_le_bytes(*end)).filter(|n| *n > 0)
}

pub(crate) fn validate(frame: &Frame) -> Result<(), FrameError> {
    use crate::{component_instance, roles::directory};
    let ack = frame.header.flags & flags::TELL_ACK != 0;
    let one_way = frame.header.frame_type == frame_type::TELL && !ack;
    let wide = frame.header.flags & flags::DIRECT_SERIAL != 0;
    let direct_flags = if one_way {
        flags::DIRECT_SERIAL | flags::TELL_WINDOW
    } else {
        0
    };
    let payload_size = match frame.header.frame_type {
        frame_type::ASK if !ack => frame.borrowed_ask_payload()?.len(),
        frame_type::TELL => frame.split_trace_parent()?.1.len(),
        _ => return Err(invalid(frame)),
    };
    if (frame.header.correlation_id != 0) != (!one_way || wide)
        || (!one_way && frame.header.seq != crate::frame::SEQ_NONE)
        || frame.header.flags
            & !(flags::HOP_BUDGET
                | direct_flags
                | flags::TELL_ACK
                | flags::URGENT
                | flags::TRACE_CONTEXT
                | flags::ACTOR_ORIGIN
                | flags::TRACING)
            != 0
        || (frame.type_key == crate::ordered::DATA_KEY && !one_way)
        || (frame.type_key == crate::ordered::ADMIT_KEY && !ack)
        || matches!(
            frame.type_key.as_str(),
            crate::ordered::CONTROL_KEY
                | crate::durable::DURABLE_KEY
                | component_instance::KEY
                | component_instance::receipts::QUERY
                | component_instance::receipts::TRACKED
                | crate::mirror_control::target::KEY
                | directory::client::CLIENT_KEY
                | directory::client::READ_KEY
                | directory::network::RAFT_KEY
                | directory::membership::KEY
                | directory::ownership::KEY
        )
        || millis(frame).is_none()
        || payload_size < WIDTH
    {
        return Err(invalid(frame));
    }
    Ok(())
}

pub(crate) fn take(frame: &mut Frame) -> Result<Option<Instant>, FrameError> {
    if frame.header.flags & flags::HOP_BUDGET == 0 {
        return Ok(None);
    }
    validate(frame)?;
    let ms = millis(frame).ok_or_else(|| invalid(frame))?;
    frame.payload.truncate(frame.payload.len() - WIDTH);
    frame.header.flags &= !flags::HOP_BUDGET;
    Ok(Some(Instant::now() + Duration::from_millis(u64::from(ms))))
}

fn remaining(deadline: Instant) -> Option<u32> {
    let ms = deadline
        .saturating_duration_since(Instant::now())
        .as_millis();
    u32::try_from(ms).ok().filter(|ms| *ms > 0)
}

// Reserve the trailer before asking the writer for its byte quota.
pub(crate) fn append(frame: &mut Frame, deadline: Instant) -> Result<(), FrameError> {
    if frame.header.flags & flags::HOP_BUDGET != 0 {
        return Err(invalid(frame));
    }
    frame.validate_size(crate::frame::MAX_FRAME_LEN - WIDTH as u32)?;
    let mut payload = BytesMut::with_capacity(frame.payload.len() + WIDTH);
    payload.put_slice(&frame.payload);
    payload.put_u32_le(remaining(deadline).ok_or_else(|| invalid(frame))?);
    frame.payload = payload.freeze();
    frame.header.flags |= flags::HOP_BUDGET;
    validate(frame)
}

// Refresh the same four bytes after queue admission without increasing the reservation.
pub(crate) fn refresh(frame: &mut Frame, deadline: Instant) -> bool {
    if frame.header.flags & flags::HOP_BUDGET == 0 || frame.payload.len() < WIDTH {
        return false;
    }
    let mut data = BytesMut::from(std::mem::take(&mut frame.payload));
    let Some(ms) = remaining(deadline) else {
        return false;
    };
    let offset = data.len() - WIDTH;
    data[offset..].copy_from_slice(&ms.to_le_bytes());
    frame.payload = data.freeze();
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[tokio::test]
    async fn tell_budget_supports_wide_serial_and_rejects_batches_and_false_correlations() {
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut frame = Frame::tell("/echo", "business", Bytes::from_static(b"job"));
        append(&mut frame, deadline).unwrap();
        assert!(Frame::batch(&[frame.clone(), frame.clone()]).is_err());
        frame.header.correlation_id = 9;
        assert!(frame.validate_payload_flags().is_err());
        frame.header.flags |= flags::DIRECT_SERIAL | flags::TELL_WINDOW;
        frame.header.seq = 1;
        assert!(frame.validate_payload_flags().is_err());
        frame.header.correlation_id = u64::from(u32::MAX) + 1;
        frame.validate_payload_flags().unwrap();
        frame.header.hop_count = 1;
        assert!(frame.validate_payload_flags().is_err());
        frame.header.hop_count = 0;
        assert!(take(&mut frame).unwrap().is_some());
        assert_eq!(frame.payload.as_ref(), b"job");
    }

    #[tokio::test]
    async fn completion_budget_needs_both_receipts_and_specific_negotiation() {
        use crate::{handshake::caps, transport::FrameSender};
        let deadline = Instant::now() + Duration::from_secs(5);
        for receipts in [false, true] {
            for negotiated in [false, true] {
                let (tx, mut rx) = tokio::sync::mpsc::channel(1);
                let mut sender = FrameSender::capability_test_sender(
                    tx,
                    "target",
                    if receipts { caps::TELL_COMPLETION } else { 0 },
                );
                sender.ask_budget = !negotiated;
                sender.completion_budget = negotiated;
                let mut frame = Frame::tell_with_ack(7, "/echo", "business", Bytes::new());
                append(&mut frame, deadline).unwrap();
                assert_eq!(sender.send(frame).await.is_ok(), receipts && negotiated);
                assert_eq!(rx.try_recv().is_ok(), receipts && negotiated);
            }
        }
        let mut durable =
            Frame::tell_with_ack(7, "/echo", crate::durable::DURABLE_KEY, Bytes::new());
        assert!(append(&mut durable, deadline).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn ask_budget_trailer_rejects_zero_truncation_and_non_business_frames() {
        let mut frame = Frame::ask(3, "/work", "test", Bytes::new(), Some("reply"));
        let at = Instant::now() + Duration::from_millis(35);
        let pristine = frame.clone();
        append(&mut frame, at).unwrap();
        assert!(append(&mut frame, at).is_err());
        let mut truncated = frame.clone();
        truncated.payload.truncate(truncated.payload.len() - 1);
        assert!(truncated.validate_payload_flags().is_err());
        let mut wrong = frame.clone();
        wrong.header.frame_type = frame_type::TELL;
        assert!(wrong.validate_payload_flags().is_err());
        let mut zero = frame.clone();
        let mut data = zero.payload.to_vec();
        let offset = data.len() - WIDTH;
        data[offset..].fill(0);
        zero.payload = data.into();
        assert!(zero.validate_payload_flags().is_err());
        assert_eq!(take(&mut frame).unwrap(), Some(at));
        assert_eq!(frame.payload, pristine.payload);
        assert_eq!(frame.header.flags, pristine.header.flags);
        assert!(append(&mut frame, Instant::now() + Duration::from_micros(999)).is_err());
    }
}
