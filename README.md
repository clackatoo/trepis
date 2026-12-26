# Trepis

Replicate state between independent graphs over a host-supplied channel. Define a schema per publication. Use a fresh identity whenever continuity of history or receipts cannot be established. The authority grants access. A serialised reference identifies data and confers no access by itself.

```rust
use trepis::{Schema, PublicationRef, Rejected};
enum Display {}
impl Schema for Display {
    type Identity = u64;
    type State = Vec<u8>;
    type Version = u64;
}
let screen = PublicationRef::<Display>::new(17);
let mut feed = screen.begin();
assert!(feed.attached(1, 2)); // one catch-up notification
let mut view = screen.mirror(&trellis::Graph::new(), "display", vec![0], 1);
let base = feed.advance(Some(1), Some(2)).unwrap();
let previous = view.snapshot();
let lease = view.ticket();
view.apply(lease, base, 2, |frame| { frame[0] = 9; true }).unwrap();
assert_eq!(previous[0], 0);
assert_eq!(view[0], 9);
assert_eq!(view.apply(lease, 3, 4, |_| unreachable!()), Err(Rejected::Gap));
view.accept(screen, view.ticket(), vec![7], 4).unwrap();
```

A mirror owns exactly one working root. Its reactive stamp tracks version, freshness and generation. Read the root under its owner's normal access boundary. Capture the ticket when issuing work. Validate a delta before modifying the root. Rebuild from a full replacement after a gap. `Feed` coalesces invalidations until the next read. Hold the source lock when registering, completing attachment or advancing. Queue delivery on the same ordered stream.

`Demand` counts compatible consumers. Include authority, access scope and projection parameters in the key. Retry refused detach messages. `Detached` bounds clean read-only cache entries. Writable replicas and unconfirmed mutations live separately.

For a keyed subscription, send a complete `Selection` with its acknowledgement barrier. The host's registered operation validates its parameters and updates `Selected` with fresh leases for new keys. `Audience` groups overlapping consumers. `ProjectionCache` computes once per key, checks delivery per lease and retries refusals. Use one cache per source, projection and access context. Recheck leases at delivery. `Window` and `Projection` cover stable ranges, anchors, tails and partial availability.

`Outbox` admits intents before applying them. The host handles domain changes and persistence. Mark a mutation reflected only after verifying that the authoritative outcome is represented locally. After a disconnect preserve the working root and operation identities. A transport failure alone cannot tell you whether an accepted operation ran.
