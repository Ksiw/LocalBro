//! MQTT 5 session expiry is measured from disconnect using the monotonic clock.
use super::{varint_at, RouterState, Arc, Shared, discard_session, Instant, Duration};

pub(super) fn disconnect(body: &[u8], original: u32) -> Result<u32, u8> {
    // A missing reason code means normal disconnection. Other properties
    // remain outside the experimental subset.
    if body.len() < 2 {
        return Ok(original);
    }
    let mut pos = 1;
    let len = varint_at(body, &mut pos).map_err(|_| 0x81u8)?;
    if len != body.len() - pos {
        return Err(0x81);
    }
    let mut expiry = None;
    while pos < body.len() {
        if varint_at(body, &mut pos).map_err(|_| 0x81u8)? != 0x11 {
            return Err(0x83);
        }
        let bytes = body.get(pos..pos + 4).ok_or(0x81u8)?;
        let value = u32::from_be_bytes(bytes.try_into().unwrap());
        if expiry.is_some() || (original == 0 && value != 0) {
            return Err(0x82);
        }
        expiry = Some(value);
        pos += 4;
    }
    Ok(expiry.unwrap_or(original))
}

impl RouterState {
    pub(super) fn cancel_expiry(&mut self, id: &str) {
        if let Some((key, session)) = self.sessions.get_key_value(id) {
            if let Some(deadline) = session.deadline {
                self.deadlines.remove(&(deadline, key.clone()));
                self.sessions.get_mut(id).unwrap().deadline = None;
            }
        }
    }

    // Called only by the current owner, never by a displaced connection.
    pub(super) fn end_session(&mut self, id: &Arc<str>, seconds: u32, shared: &Shared) {
        match seconds {
            0 => discard_session(self, id, shared),
            u32::MAX => {}
            seconds => {
                if let Some(session) = self.sessions.get_mut(id) {
                    let deadline = Instant::now() + Duration::from_secs(seconds.into());
                    session.deadline = Some(deadline);
                    self.deadlines.insert((deadline, id.clone()));
                }
            }
        }
    }

    pub(super) fn expire_due(&mut self, now: Instant, shared: &Shared) {
        self.due_wills(now, shared);
        while let Some((deadline, id)) = self.deadlines.first() {
            if *deadline > now {
                break;
            }
            let id = id.clone();
            self.deadlines.pop_first();
            discard_session(self, &id, shared);
        }
    }
}
