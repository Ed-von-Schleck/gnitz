//! Replication, as a follower drives it: the snapshot a bootstrap reads, the
//! zones a primary committed after a position, a server's position, and
//! promotion.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use gnitz_wire::ClientVerb;
use gnitz_wire::repl::{Piece, ReplCut, ReplJoined, ReplPoll};

use gnitz_wire::FrameBytes;

use crate::connection::{Request, Train};
use crate::{ClientError, GnitzClient, ProtocolError, Schema, ZSetBatch};

/// The rows one member of a committed zone carries: of a base table, or of a
/// system family when `target` is below [`gnitz_wire::FIRST_USER_TABLE_ID`].
#[derive(Debug)]
pub struct ReplGroup {
    pub target: u64,
    pub rows: ZSetBatch,
}

/// One zone a primary committed, at its replication position: its members
/// that carry rows, in order.
#[derive(Debug)]
pub struct ReplZone {
    pub position: u64,
    pub groups: Vec<ReplGroup>,
}

/// A `REPL_POLL` answer: the zones after the position asked for, and the
/// position they reach.
#[derive(Debug)]
pub struct ReplReply {
    pub zones: Vec<ReplZone>,
    pub reached: u64,
}

/// A `REPL_POLL` answer as its frames arrive: each member's rows held as one
/// train, decoded into one batch once the member ends.
#[derive(Default)]
pub(crate) struct ReplTrain {
    zones: Vec<ReplZone>,
    /// The member in progress: its piece and its rows so far.
    member: Option<(Piece, Train)>,
    /// The index the next member of the last zone takes.
    next_group: u32,
    /// The last zone has not ended.
    open: bool,
    /// Each shape record met, decoded once.
    schemas: HashMap<Vec<u8>, Arc<Schema>>,
}

impl ReplTrain {
    /// Take one frame of `piece`: its shape record at `record`, and its data
    /// block, if any, at `block`. `Err` for frames no server sends: a zone left
    /// open, a member out of order or naming two relations.
    pub(crate) fn take(
        &mut self,
        piece: Piece,
        frame: &mut FrameBytes<'_>,
        record: Range<usize>,
        block: Option<Range<usize>>,
    ) -> Result<(), ProtocolError> {
        let schema = self.schema(&frame[record])?;
        match &self.member {
            Some((held, train)) if (held.position, held.group) == (piece.position, piece.group) => {
                if held.target != piece.target || !Arc::ptr_eq(train.schema(), &schema) {
                    return Err(bad("a member naming two relations"));
                }
            }
            _ => {
                self.end_member()?;
                if !self.open {
                    self.zones.push(ReplZone {
                        position: piece.position,
                        groups: Vec::new(),
                    });
                    self.next_group = 0;
                }
                if self.zones.last().is_some_and(|z| z.position != piece.position) {
                    return Err(bad("a zone left open"));
                }
                if piece.group != self.next_group {
                    return Err(bad("a member out of order"));
                }
                self.next_group += 1;
                self.member = Some((piece, Train::new(piece.target, &schema)));
            }
        }
        if let (Some(block), Some((_, train))) = (block, &mut self.member) {
            train.take(frame, block, true)?;
        }
        self.open = !piece.zone_end;
        Ok(())
    }

    /// `record` decoded, once per answer.
    fn schema(&mut self, record: &[u8]) -> Result<Arc<Schema>, ProtocolError> {
        if let Some(schema) = self.schemas.get(record) {
            return Ok(Arc::clone(schema));
        }
        let schema = Arc::new(Schema::from_record(record).map_err(ProtocolError::DecodeError)?);
        self.schemas.insert(record.to_vec(), Arc::clone(&schema));
        Ok(schema)
    }

    /// The member in progress, decoded into its zone unless it carries no rows.
    fn end_member(&mut self) -> Result<(), ProtocolError> {
        let Some((piece, mut train)) = self.member.take() else {
            return Ok(());
        };
        let rows = train.finish(None)?;
        if !rows.is_empty() {
            let zone = self.zones.last_mut().expect("a member's zone is pushed with it");
            zone.groups.push(ReplGroup { target: piece.target, rows });
        }
        Ok(())
    }

    /// The answer, at the terminal naming the position `reached`.
    pub(crate) fn finish(&mut self, reached: u64) -> Result<ReplReply, ProtocolError> {
        self.end_member()?;
        if self.open {
            return Err(bad("the last zone left open"));
        }
        Ok(ReplReply {
            zones: std::mem::take(&mut self.zones),
            reached,
        })
    }
}

fn bad(what: &str) -> ProtocolError {
    ProtocolError::DecodeError(format!("replication reply: {what}"))
}

impl GnitzClient {
    /// Pin a snapshot at a durable replication position, for a bootstrap.
    pub async fn repl_open(&mut self) -> Result<ReplCut, ClientError> {
        let sent = self.session.submit_header(ClientVerb::ReplOpen, 0, 0, &[]);
        Ok(ReplCut::read(&self.wait(sent).await?))
    }

    /// The zones committed after `poll.after` of `poll.history`. Refused
    /// [`gnitz_wire::WireStatus::ReplExpired`] for a position the server no
    /// longer holds.
    pub async fn repl_poll(&mut self, poll: ReplPoll) -> Result<ReplReply, ClientError> {
        let sent = self.session.submit_repl_poll(&poll);
        self.wait(sent).await
    }

    /// The server's history and replication position, once the position is
    /// at or past `at` or `wait` passed: a follower's applied position, a
    /// primary's last durable one.
    pub async fn repl_status(&mut self, at: u64, wait: Duration) -> Result<(u64, u64), ClientError> {
        let wait = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        let sent = self.session.submit_header(ClientVerb::ReplStatus, at, wait, &[]);
        let hdr = self.wait(sent).await?;
        Ok((hdr.target_id, hdr.arg0))
    }

    /// Where a server whose last zone is `last` of `history` stands in this
    /// server's log. Refused [`gnitz_wire::WireStatus::ReplExpired`] where the
    /// log holds no such point, and [`gnitz_wire::WireStatus::ReplBehind`]
    /// while the server has not yet applied as far.
    pub async fn repl_join(&mut self, history: u64, last: u64) -> Result<ReplJoined, ClientError> {
        let sent = self.session.submit_header(ClientVerb::ReplJoin, history, last, &[]);
        Ok(ReplJoined::read(&self.wait(sent).await?))
    }

    /// Stop following: from here on, the server takes writes.
    pub async fn promote(&mut self) -> Result<(), ClientError> {
        self.ack(Request::Promote).await.map(drop)
    }
}

#[cfg(test)]
#[path = "tests/repl.rs"]
mod tests;
