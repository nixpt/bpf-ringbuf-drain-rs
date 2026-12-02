//! Async wrapper around aya's BPF ring buffer for use with tokio.
//!
//! Bridges aya's `RingBuf` (which has no native async API) into the tokio
//! reactor via `AsyncFd`. Use `wait_and_drain` in a `tokio::select!` to react
//! to ring-buffer events alongside timers and shutdown signals.
//!
//! Extracted from an internal BPF daemon so any future BPF
//! observability consumer can reuse the drain plumbing without depending on
//! daemon-specific types.
//!
//! # Example
//!
//! ```ignore
//! use bpf_ringbuf_drain::RingBufDrain;
//! use std::time::Duration;
//! use tokio::time;
//!
//! let mut drain = RingBufDrain::new(ring_buf)?;
//! loop {
//!     tokio::select! {
//!         res = drain.wait_and_drain(parse_event, |event| handle(event)) => {
//!             res?;
//!         }
//!         _ = time::sleep(Duration::from_millis(100)) => {}
//!     }
//! }
//! ```

use std::borrow::Borrow;
use std::io;

use aya::maps::{ring_buf::RingBuf, MapData};
use tokio::io::unix::AsyncFd;

/// Async wrapper around an aya BPF `RingBuf`.
///
/// Owns the `AsyncFd<RingBuf<T>>` registration; the `RingBuf` is moved
/// inside on `new` and returned on `into_inner`.
///
/// `T` is whatever owns the underlying `MapData` — in practice this is
/// `&mut MapData` (from `RingBuf::try_from(bpf.map_mut(name)?)`) or an
/// owned `MapData`; both implement `Borrow<MapData>`.
pub struct RingBufDrain<T: Borrow<MapData>> {
    async_fd: AsyncFd<RingBuf<T>>,
}

impl<T: Borrow<MapData>> RingBufDrain<T> {
    /// Wrap a `RingBuf` for tokio-driven draining. The fd inside the ring
    /// buffer is registered with the tokio reactor; readiness on that fd
    /// drives the `wait_and_drain` future.
    pub fn new(ring: RingBuf<T>) -> io::Result<Self> {
        let async_fd = AsyncFd::new(ring)?;
        Ok(Self { async_fd })
    }

    /// Wait for the ring to be readable, then drain all currently-available
    /// items. Each item is passed to `parse`; if `parse` returns `Some(e)`,
    /// `e` is forwarded to `on_event`. Items that fail to parse (malformed
    /// bytes, wrong size) are silently skipped.
    ///
    /// This is the only call site that holds the `AsyncFd` readiness guard,
    /// so it composes cleanly with `tokio::select!`.
    pub async fn wait_and_drain<Ev, FParse, FOnEvent>(
        &mut self,
        parse: FParse,
        mut on_event: FOnEvent,
    ) -> io::Result<()>
    where
        Ev: Copy,
        FParse: Fn(&[u8]) -> Option<Ev>,
        FOnEvent: FnMut(Ev),
    {
        let mut guard = self.async_fd.readable_mut().await?;
        let ring = guard.get_inner_mut();
        while let Some(item) = ring.next() {
            if let Some(event) = parse(&item) {
                on_event(event);
            }
        }
        guard.clear_ready();
        Ok(())
    }

    /// Consume the wrapper and return the inner `RingBuf<T>`.
    pub fn into_inner(self) -> RingBuf<T> {
        self.async_fd.into_inner()
    }
}

/// Parse a `T` from the front of a byte slice, copying it out unaligned: the
/// BPF ring buffer wire format convention.
///
/// Returns `None` if `data` is shorter than `size_of::<T>()`; extra trailing
/// bytes are ignored.
///
/// `T` must be [`bytemuck::AnyBitPattern`]: every bit pattern of its size is a
/// valid value, so a record from the BPF side cannot produce an invalid one.
/// `bool`, references, `char` and enums do not qualify and are rejected at
/// compile time:
///
/// ```compile_fail
/// let _ = bpf_ringbuf_drain::parse_copy::<bool>(&[2]);
/// ```
///
/// ```compile_fail
/// let _ = bpf_ringbuf_drain::parse_copy::<&u8>(&[0; 8]);
/// ```
///
/// A `#[repr(C)]` event struct opts in with the derive (padding is allowed):
///
/// ```
/// use bpf_ringbuf_drain::parse_copy;
///
/// #[derive(Clone, Copy, bytemuck::AnyBitPattern)]
/// #[repr(C)]
/// struct Ev { pid: u32, bytes: u32 }
///
/// let ev = parse_copy::<Ev>(&[1, 0, 0, 0, 2, 0, 0, 0]).unwrap();
/// assert_eq!((ev.pid, ev.bytes), (1, 2));
/// ```
pub fn parse_copy<T: bytemuck::AnyBitPattern>(data: &[u8]) -> Option<T> {
    let head = data.get(..core::mem::size_of::<T>())?;
    Some(bytemuck::pod_read_unaligned(head))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq, Copy, Clone, bytemuck::AnyBitPattern)]
    #[repr(C)]
    struct Foo {
        a: u32,
        b: u64,
    }

    #[test]
    fn parse_copy_round_trip() {
        let f = Foo {
            a: 42,
            b: 0xdeadbeefcafebabe,
        };
        // Built field by field: the struct has 4 bytes of padding, which a
        // raw view of `f` would read uninitialised.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&f.a.to_ne_bytes());
        bytes.extend_from_slice(&[0; 4]);
        bytes.extend_from_slice(&f.b.to_ne_bytes());
        assert_eq!(bytes.len(), std::mem::size_of::<Foo>());
        let parsed = parse_copy::<Foo>(&bytes).unwrap();
        assert_eq!(parsed, f);
    }

    #[test]
    fn parse_copy_ignores_trailing_bytes_and_unaligned_start() {
        let mut bytes = vec![0u8; 1 + std::mem::size_of::<Foo>() + 3];
        bytes[1] = 7;
        let parsed = parse_copy::<Foo>(&bytes[1..]).unwrap();
        assert_eq!(parsed, Foo { a: 7, b: 0 });
    }

    #[test]
    fn parse_copy_short_input_returns_none() {
        let bytes = [0u8; 4];
        assert!(parse_copy::<Foo>(&bytes).is_none());
    }

    #[test]
    fn parse_copy_empty_returns_none() {
        assert!(parse_copy::<Foo>(&[]).is_none());
    }

    #[test]
    fn parse_copy_exact_size_succeeds() {
        let bytes = vec![0u8; std::mem::size_of::<Foo>()];
        let parsed = parse_copy::<Foo>(&bytes).unwrap();
        assert_eq!(parsed, Foo { a: 0, b: 0 });
    }
}
