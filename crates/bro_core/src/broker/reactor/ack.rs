//! MQTT 5 `QoS` acknowledgement tails. No properties are forwarded: Reason
//! String and User Property apply only to this hop.
use super::{str_at, varint_at};

fn text(body: &[u8], pos: &mut usize) -> Result<(), u8> {
    let value = str_at(body, pos).map_err(|_| 0x81u8)?;
    if value.contains('\0') {
        return Err(0x81);
    }
    Ok(())
}

pub(super) fn reason(kind: u8, body: &[u8]) -> Result<u8, u8> {
    if body.len() < 2 || body[..2] == [0, 0] {
        return Err(0x81);
    }
    let code = body.get(2).copied().unwrap_or(0);
    let valid = match kind {
        4 | 5 => matches!(
            code,
            0 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
        ),
        6 | 7 => matches!(code, 0 | 0x92),
        _ => false,
    };
    if !valid {
        return Err(0x81);
    }
    if body.len() <= 3 {
        return Ok(code);
    }
    let mut pos = 3;
    let len = varint_at(body, &mut pos).map_err(|_| 0x81u8)?;
    if body.len() - pos != len {
        return Err(0x81);
    }
    let mut reason_seen = false;
    while pos < body.len() {
        match varint_at(body, &mut pos).map_err(|_| 0x81u8)? {
            0x1f if !reason_seen => {
                reason_seen = true;
                text(body, &mut pos)?;
            }
            0x26 => {
                text(body, &mut pos)?;
                text(body, &mut pos)?;
            }
            _ => return Err(0x82),
        }
    }
    Ok(code)
}
