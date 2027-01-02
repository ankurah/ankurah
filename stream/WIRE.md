# Stream format, version 1

All integers are unsigned big endian unless a value tag says otherwise.
The eight-byte header is ASCII `ANKENU` (unsigned) or `ANKENV` (signed)
followed by `00 01`. Both modes share the record format. The application
chooses one before decoding and rejects a mismatched header before releasing
any writes. Each record has a u8 tag, a u32 payload length and exactly that
many payload bytes. I/O chunk boundaries have no meaning. Reserved tags, invalid widths, duplicate dictionary definitions,
undefined indices, and content after the ending are errors.

| Tag | Content payload |
| --- | --- |
| 1 | Dictionary definition: full 32-byte EntityId. Its index is the next dense u32, starting at zero. |
| 2 | Write an entity. Target, entry flag u8, components. |
| 4 | End. Write count u64, component occurrence count u64, property occurrence count u64. |
| 5 | Designate the entry point. Target only. |
| 6 | Optional stream ID, 28 bytes. Valid only as the first record after the header. |
| 128 | Signature, described below. |
| 255 | Empty terminator. |

The stream ID adds 33 bytes when present and zero when omitted. Anonymous
references always encode just the slot. With an ID, readers reconstruct
`RefTarget::IdentifiedStream` from the ID and slot. Otherwise each reader allocates a
fresh `LocalRefScope` for its `RefTarget::Local` references.

Every write carries its target. A zero byte introduces an anonymous slot
(u32). A one byte introduces a durable EntityId (32 bytes). The two address
spaces are independent. A durable entity never consumes an anonymous slot.
The dictionary indexes component and property definitions only.

Anonymous slots are allocated locally by the writer. Reservations emit no
records. Writes can arrive in any order, repeat a target, or refer to a
target that never arrives. Readers need no history of previously seen slots
or IDs. Slot numbers must be below the configured entity limit.

A stream can have at most one entry point. Designate it with the entry
flag of a write or with a separate tag-5 record. Both are optional.

Components are `count: u32`, followed by each component's dictionary index u32,
must-understand flag u8, property count u32, and properties. Each property is its
dictionary index u32 followed by `value_length: u32` and value bytes. Flags are
exactly zero or one. Each component ID may occur once per record and each
property ID once per component. All occurrences of a shared property in one
record must have identical canonical value bytes. The Rust writer preserves
component argument order and repeats the last supplied value at every
occurrence. Omitted properties do not participate. Receivers reject
conflicting bytes within a record.

Every supplied property replaces the current value for that property across
the entity. Omitted fields retain their resident values. If the reader has
released the entity, only the fields in the new write are available.
Within the stream, a component definition retains its must-understand
flag and a property definition retains its value type. Tags 6 and 10
share the reference type. The End counters and resource limits count
every write and every component and property occurrence, including repeats.

Each value begins with a one-byte tag: 0 = i16, 1 = i32, 2 = i64 (two's complement,
big endian); 3 = f64 (exact IEEE-754 bits, big endian); 4 = bool (one flag byte);
5 = UTF-8 string; 6 = EntityId[32]; 7 = opaque object bytes; 8 = binary bytes;
9 = canonical JSON UTF-8; 10 = anonymous slot u32. Variable-width values occupy
all their remaining value bytes. Floats compare their exact bits, including signed
zero and NaN payloads. JSON is compact, object keys are recursively sorted by
Rust UTF-8 string order, and strings use serde_json escaping. Write integers
in the i64 or u64 range as decimal digits. For every other number, use the
shortest round-tripping finite binary64 spelling produced by Ryū, including
the decimal point for `1.0` and the sign for `-0.0`. Readers parse with
float-roundtrip precision and reject any spelling that changes on re-encoding.
JSON is limited to 64 nested containers, including empty containers.

Tag 6 identifies a target by entity ID, whether or not that entity appears
in the stream. Tag 10 identifies a slot in this stream. The reader uses
the stream ID, when present, or its own local scope to interpret the slot.

## Unsigned completion

Unsigned streams omit tag 128 entirely. A signature record is an error.
End must match the decoded counters and be followed by an empty terminator.
A missing ending, partial record or early EOF is an error. The unsigned
trailer occupies 34 bytes. The header selects syntax and carries no proof of
identity or integrity. Content authentication, when needed, comes from the
channel or a separate application decision.

## Signed transcript and signature statement

SHA-256 is updated with the exact header and exact complete content frames, tags
1, 2, 4, 5 and 6 including their type and length bytes. Tag 128 signatures and tag 255 are
excluded. End is content: its exact framing and counters are included before final
signatures. Counts and byte lengths in each signature describe this actual
cumulative transcript, including the header's bytes but excluding it from the
record count.

The Ed25519 signed message is the concatenation of:

1. ASCII `ankurah-envelope/signature/v1` followed by a zero byte.
2. Scheme byte 1 (Ed25519 over this statement; this is **not** Ed25519ph).
3. Signer's Ed25519 verification key, 32 bytes.
4. Boundary kind byte: 0 prefix, 1 final.
5. Cumulative content record count u64.
6. Cumulative transcript byte length u64.
7. SHA-256 transcript digest, 32 bytes.

The signature record payload is items 2–7 followed by the Ed25519 signature's
64 bytes: exactly 146 bytes. Verification first matches every boundary field to
the parser's actual transcript state, then uses ed25519-dalek `verify_strict`.
Prefix signatures are permitted only before End. Final signatures are permitted
only after End; all endorse the same frozen transcript. A signer can appear at
most once at a particular boundary. Each attempt is subject to signature limits.

Only signatures may follow End before the empty terminator. The reader requires
at least one verified final signature and the terminator; EOF after a verified
prefix, End, or final signature is incomplete. The reader stops exactly after the
terminator, allowing another stream or application bytes on the transport.

Signatures are independent. Removing an optional endorsement leaves other
endorsements valid; requiring a particular signer or quorum is application policy.
A prefix signed by Alice does not become final because Bob signed a later boundary.
The key is an authentication identity, not proof of authority. No request/replay
policy is encoded implicitly.

## Resource and failure boundaries

`Limits` defaults to 16 MiB per frame, 256 MiB total bytes, 100,000 dictionary
entries and entity writes, 1,000,000 component and property occurrences, and 1,024
signatures. Readers check frame and total-byte limits before payload allocation,
and count limits before iteration. These limit encoded bytes and logical items,
not exact heap allocation: decoded JSON/container overhead, map entries, and
explicitly collected Graph values can consume more memory than the wire bytes. Unknown component/property identities remain
generic data; unknown record/value tags are unsupported version-1 syntax.

The signed writer reserves 185 bytes for End, one final signature and the terminator.
Additional final signers require 151 bytes each and a signature slot per key.
A writer validates an entire operation before its first byte is emitted. Operations
serialize through shared writer state and await the sink. I/O error or cancellation
after acceptance permanently poisons the stream: no later successful finish can
hide a partial record. Cancellation of a call still waiting for the writer lock
adds nothing and does not poison another accepted call. Finishing seals submissions
synchronously, completes earlier accepted output, writes End/signatures/terminator,
and flushes without closing the sink. Completed failures preserve sink ownership;
canceling finish drops the sink immediately if the writer is idle, or when an
in-flight operation releases the writer state. Surviving entity handles do not
retain that canceled sink.

Canceling a read preserves partial frames and batches awaiting verification.
An I/O, validation or signature error makes subsequent reads fail. Neither
side can retract bytes already consumed by
the other side. In particular, an error during flush can coexist with a fully
received, valid signed stream; application retry semantics must account for it.

## Ordered lists

`ListReader` restricts the existing version 1 records. A stream ID is
required. Each write inserts the next anonymous slot, starting at zero.
Only the first write may set the entry flag. Unsigned lists deliver every
complete write immediately. For signed lists the application supplies
the expected ID, key and checkpoint window out of band. Every group
requires a non-final signature from that key before delivery. The end
requires its own final signature and terminator, even for an empty list.

A window closes at the first write reaching its count or byte threshold.
Count wire bytes through that write from the end of the preceding signature,
or from the start of the stream for the first group, including the header,
ID and dictionary records. The crossing write is allowed in full, subject
to the frame limit. The next record must be a signature. Earlier checkpoints
are allowed. The default window requires a checkpoint after every write.
