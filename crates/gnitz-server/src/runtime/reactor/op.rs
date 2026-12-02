//! One-shot ops: an SQE that posts one CQE to one awaiter, the two meeting in a
//! slot freed by the later of them, and the deadline past which an op is
//! cancelled. `fsync`, `child_exit` and `read` are three; `conn` pushes the
//! rest.

use std::any::Any;

use super::*;

/// The low 32 bits of a one-shot op's id, its slot. The 24 bits above them
/// that `ID_MASK` keeps count the ops pushed, wrapping, so a cancel still
/// queued when its op completes and the slot is reused (a submit that failed or
/// took only part of the SQ) names its own op, not the slot's next one.
const OP_SLOT_MASK: u64 = 0xFFFF_FFFF;

/// Every one-shot op in flight.
#[derive(Default)]
pub(super) struct Ops {
    /// Each op's slot, freed by the later of its CQE and its awaiter's end
    /// (taking the result, or being dropped), and then reused.
    slots: RefCell<Slab<OpSlot>>,
    /// No op is past its deadline before this; `None` only when no op has one.
    due: Cell<Option<Instant>>,
    /// Ops pushed. Each op's id holds this count, cut to the bits above its
    /// slot that `ID_MASK` keeps.
    pushed: Cell<u64>,
}

/// Where a one-shot op's CQE `res` meets its awaiter, and the deadline past
/// which the op is cancelled.
struct OpSlot {
    state: OpState,
    /// The deadline, and the op's `user_data` its cancel names; `None` for an
    /// op without one, and once it is cancelled or has completed.
    deadline: Option<(Instant, u64)>,
}

enum OpState {
    /// No CQE yet; the waker of the awaiter's last poll.
    Waiting(Option<Waker>),
    /// The CQE's `res`, not yet taken by the awaiter.
    Done(i32),
    /// The awaiter was dropped before the CQE and left here what the SQE
    /// names. The CQE frees the slot.
    Abandoned(Box<dyn Any>),
}

impl Ops {
    /// Slots held: ops in flight, and results no awaiter has taken.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.slots.borrow().len()
    }

    /// Ops pushed so far.
    #[cfg(test)]
    pub(super) fn pushed(&self) -> u64 {
        self.pushed.get()
    }

    /// The CQE of the op `user_data` names came, with `res`.
    pub(super) fn complete(&self, user_data: u64, res: i32) {
        let slot = (user_data & OP_SLOT_MASK) as usize;
        let mut slots = self.slots.borrow_mut();
        let entry = slots.get_mut(slot).expect("an op's slot lives until its CQE");
        entry.deadline = None;
        match std::mem::replace(&mut entry.state, OpState::Done(res)) {
            OpState::Waiting(waker) => {
                if let Some(w) = waker {
                    w.wake();
                }
            }
            OpState::Abandoned(carry) => {
                slots.remove(slot);
                drop(slots);
                // Outside the borrow: the carry may hold the last handle on a
                // connection.
                drop(carry);
            }
            OpState::Done(_) => unreachable!("a second CQE for op {user_data:#x}"),
        }
    }
}

/// The awaiter of a one-shot op: yields its CQE `res` and its carry. It holds
/// `carry`, what the SQE names, until the CQE; dropped before it, it leaves
/// `carry` to the slot.
pub(super) struct Op<C: 'static> {
    reactor: Reactor,
    user_data: u64,
    /// `None` once the result is taken and the slot freed.
    carry: Option<C>,
}

impl<C: 'static> Op<C> {
    fn slot(&self) -> usize {
        (self.user_data & OP_SLOT_MASK) as usize
    }

    /// What the SQE names.
    pub(super) fn carry(&self) -> &C {
        self.carry.as_ref().expect("an op holds its carry until its end")
    }

    /// Cancel this op, which has not completed: its CQE comes early,
    /// `-ECANCELED` (or `-EINTR`) unless it was completing anyway. Queued like
    /// any SQE. Clears its deadline, which has nothing left to cancel.
    pub(super) fn cancel(&self) {
        self.reactor.ops.slots.borrow_mut()[self.slot()].deadline = None;
        self.reactor.cancel_op(self.user_data);
    }

    /// Cancel this op, should it not have completed by `at`, by the first pass
    /// that begins at or past `at`, whether the op is awaited or abandoned by
    /// then. Replaces an earlier deadline. The deadline costs no entry in the
    /// deadline map: it is kept in the op's slot, which that pass walks.
    pub(super) fn cancel_at(&self, at: Instant) {
        let ops = &self.reactor.ops;
        ops.slots.borrow_mut()[self.slot()].deadline = Some((at, self.user_data));
        ops.due.set(Some(ops.due.get().map_or(at, |due| due.min(at))));
    }
}

impl<C: 'static + Unpin> Future for Op<C> {
    type Output = (i32, C);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<(i32, C)> {
        assert!(self.carry.is_some(), "an op polled after its result");
        let slot = self.slot();
        let mut slots = self.reactor.ops.slots.borrow_mut();
        let res = match &mut slots[slot].state {
            OpState::Done(res) => *res,
            OpState::Waiting(waker) => {
                match waker {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => *waker = Some(cx.waker().clone()),
                }
                return Poll::Pending;
            }
            OpState::Abandoned(_) => unreachable!("a live op's slot marked abandoned"),
        };
        slots.remove(slot);
        drop(slots);
        Poll::Ready((res, self.carry.take().expect("checked above")))
    }
}

impl<C: 'static> Drop for Op<C> {
    fn drop(&mut self) {
        let Some(carry) = self.carry.take() else { return };
        let slot = self.slot();
        let mut slots = self.reactor.ops.slots.borrow_mut();
        if let OpState::Done(_) = slots[slot].state {
            // `carry` drops at the end, after the borrow.
            slots.remove(slot);
        } else {
            slots[slot].state = OpState::Abandoned(Box::new(carry));
        }
    }
}

impl Reactor {
    /// The earliest an op can be past its deadline.
    pub(super) fn ops_due(self) -> Option<Instant> {
        self.ops.due.get()
    }

    /// Cancel every op past its deadline, awaited or abandoned.
    pub(super) fn cancel_overdue_ops(self) {
        let now = self.now();
        if self.ops.due.get().is_none_or(|due| due > now) {
            return;
        }
        let mut due = None::<Instant>;
        for (_, slot) in self.ops.slots.borrow_mut().iter_mut() {
            match slot.deadline {
                Some((at, _)) if at > now => due = Some(due.map_or(at, |d| d.min(at))),
                Some((_, user_data)) => {
                    slot.deadline = None;
                    self.cancel_op(user_data);
                }
                None => {}
            }
        }
        self.ops.due.set(due);
    }

    /// Queue a cancel of the op `user_data` names. Its `user_data` carries the
    /// op's count, so a cancel still queued when the op completes and its slot
    /// is reused names no other op.
    fn cancel_op(self, user_data: u64) {
        let sqe = opcode::AsyncCancel::new(user_data).build();
        // SAFETY: the SQE names no memory.
        unsafe { self.push(sqe, udata(KIND_CANCEL, 0)) };
    }

    /// Queue `sqe` as a one-shot op holding `carry` until its CQE, and return
    /// its awaiter, which yields the CQE `res` and `carry`. Not submitted.
    ///
    /// # Safety
    /// As [`Self::push`]; what `carry` holds counts as valid until the CQE.
    /// `sqe` posts exactly one CQE: [`Ops::complete`] finds an op's slot by its
    /// low bits alone, so a second CQE would complete the slot's next op early
    /// and free that op's carry while its SQE still reads it.
    pub(super) unsafe fn push_op<C: 'static>(self, sqe: io_uring::squeue::Entry, carry: C) -> Op<C> {
        let slot = (self.ops.slots.borrow_mut()).insert(OpSlot {
            state: OpState::Waiting(None),
            deadline: None,
        }) as u64;
        debug_assert!(slot <= OP_SLOT_MASK, "{slot} ops in flight");
        let pushed = self.ops.pushed.get() + 1;
        self.ops.pushed.set(pushed);
        let user_data = udata(KIND_OP, pushed << OP_SLOT_MASK.count_ones() | slot);
        // SAFETY: forwarded to the caller.
        unsafe { self.push(sqe, user_data) };
        Op {
            reactor: self,
            user_data,
            carry: Some(carry),
        }
    }

    /// An fdatasync of `fd`, submitted at its first poll rather than with the
    /// pass's own submit, so it runs while the rest of the pass does. Yields
    /// the CQE `res`: 0, or a negative errno.
    pub(crate) async fn fsync(self, fd: BorrowedFd<'static>) -> i32 {
        let sqe = opcode::Fsync::new(types::Fd(fd.as_raw_fd()))
            .flags(types::FsyncFlags::DATASYNC)
            .build();
        // SAFETY: `fd` is open for the process's life; the SQE names no memory.
        let op = unsafe { self.push_op(sqe, ()) };
        self.submit();
        op.await.0
    }

    /// Resolves once child `pid` has exited, leaving it a zombie (`WNOWAIT`) for
    /// a later wait to reap. Yields how it ended, or the negative errno of a
    /// failed wait.
    pub(crate) async fn child_exit(self, pid: libc::pid_t) -> Result<libc::siginfo_t, i32> {
        // SAFETY: an all-zero `siginfo_t` is a valid value of the plain C struct.
        let info: Box<libc::siginfo_t> = Box::new(unsafe { std::mem::zeroed() });
        let sqe = opcode::WaitId::new(libc::P_PID, pid as libc::id_t, libc::WEXITED | libc::WNOWAIT)
            .infop(&*info)
            .build();
        // SAFETY: the SQE writes the boxed siginfo, which is the op's carry and
        // so stays allocated until the CQE.
        let (res, info) = unsafe { self.push_op(sqe, info) }.await;
        if res < 0 { Err(res) } else { Ok(*info) }
    }

    /// Read up to `buf.len()` bytes of `fd` into `buf`. Yields the CQE `res`,
    /// the bytes read or a negative errno, and `buf`.
    pub(crate) async fn read(self, fd: BorrowedFd<'static>, mut buf: Box<[u8]>) -> (i32, Box<[u8]>) {
        let sqe = opcode::Read::new(types::Fd(fd.as_raw_fd()), buf.as_mut_ptr(), buf.len() as u32)
            .offset(u64::MAX)
            .build();
        // SAFETY: `fd` is open for the process's life; the SQE writes `buf`,
        // which is the op's carry and so stays allocated until the CQE, and a
        // boxed slice's bytes do not move with the box.
        unsafe { self.push_op(sqe, buf) }.await
    }
}

#[cfg(test)]
#[path = "tests/op.rs"]
mod tests;
