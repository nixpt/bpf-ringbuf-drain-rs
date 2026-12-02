# bpf-ringbuf-drain

Async wrapper around [aya](https://github.com/aya-rs/aya)'s BPF `RingBuf` for
use with tokio. Bridges aya's blocking ring-buffer API into the tokio reactor
via `AsyncFd`, so a single `wait_and_drain` future can be `select!`'d against
timers and shutdown signals.

Extracted from an internal BPF daemon so any future BPF
observability consumer can reuse the drain plumbing without depending on
daemon-specific types.

## Usage

```rust,ignore
use bpf_ringbuf_drain::RingBufDrain;
use std::time::Duration;
use tokio::time;

let mut drain = RingBufDrain::new(ring_buf)?;
loop {
    tokio::select! {
        res = drain.wait_and_drain(parse_event, |event| handle(event)) => {
            res?;
        }
        _ = time::sleep(Duration::from_millis(100)) => {}
    }
}
```

The `parse` closure converts raw bytes to your event type; `on_event` is
called once per successfully-parsed event. Items that fail to parse
(malformed bytes, wrong size) are silently skipped.

## API

- `RingBufDrain::new(ring: aya::maps::ring_buf::RingBuf) -> io::Result<Self>`
- `wait_and_drain<T, FParse, FOnEvent>(&mut self, parse, on_event) -> io::Result<()>`
- `into_inner(self) -> aya::maps::ring_buf::RingBuf`

`T: Copy` (parsed event type). `parse: Fn(&[u8]) -> Option<T>`.
`on_event: FnMut(T)`.

`parse_copy<T: bytemuck::AnyBitPattern>(&[u8]) -> Option<T>` is the stock
parser. Since 0.2.0 it needs `T: AnyBitPattern` (`#[derive(Clone, Copy,
bytemuck::AnyBitPattern)]` on a `#[repr(C)]` event struct; padding is fine),
so a record from the BPF side can never produce an invalid value. 0.1 took any
`T: Copy`, which made `parse_copy::<bool>(&[2])` undefined behaviour.
