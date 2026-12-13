# Portable placement v1

A bootstrap spec freezes the legacy slot array for each replica domain. Store
IDs identify storage incarnations independently of their endpoints. Repeated
incarnations preserve their multiple slots. Explicit blackholes preserve holes
and carry empty read, copy and producer authority at bootstrap. Every live
replica has an explicit census of producer-incarnation and stream pairs.

The routing key is the exact UTF-8 name after relay rewrites. The longest
configured byte prefix selects the namespace. One empty prefix is required for
the default namespace. Every producer must agree on the routing bytes.

The frozen selector is the product of:

- The namespace.
- A cell containing one legacy slot for every distinct bootstrap ring size,
  in increasing ring-size order. The legacy selector is FNV-1a 64-bit followed
  by jump consistent hash with multiplier 2862933555777941757, unsigned
  overflow and IEEE-754 binary64 arithmetic. A larger ring retains the previous
  slot or selects one of its new slots.
- A half-open vshard range. The vshard is the low 12 bits of CRC32C
  (Castagnoli) over the routing key. The span divides 4096.

The group ID is the unpadded base64url namespace, followed by
`/cell-<decimal-slots-separated-by-hyphens>/v<start>-<end>`. An explicit map
contains every feasible cell/range in every namespace, even if it is empty.
The routing vectors in `testdata/routing-v1.json` include two names with the
same vshard and different legacy cells, plus literal, UTF-8 and tagged inputs.

Derivation orders stores, namespaces and replica domains by byte-sorted ID,
producer lanes by producer then stream, and groups by numeric cell, namespace
ID and range start. Slot order is preserved. The portable document digest is
lowercase SHA-256 of Go's compact JSON encoding of the typed document in struct
field order. Arrays retain their document order and nil arrays encode as
`null`. Typed decoding accepts JSON whitespace and key order, and rejects
unknown or duplicate fields, trailing content and malformed Unicode. It uses
Go's standard JSON string escaping. The document and digest are frozen by the
map fixture. Readers and derivation limit documents to 16 MiB.

## Authority files

A selection identifies the writer, readers and copy sources for one group and
replica, pinned by the document digest and write epoch. An optional authority
file supplies the local incarnation, its closed epoch, a pending or completed
fence, and its map and receipt history.

A fence binds the previous map, group, replica domain, writer incarnation,
operation and epoch. Its producer census must match and every stream's final
and durable sequence must agree. Coverage binds the next map, target writer and
exact fence digest, with a dominating owner frontier and all the historical
roots required by the next map. These files are content-addressed attestations.
Trusted storage adapters are responsible for issuing them and verifying the
underlying store data.

Inspection checks the complete history from revision one. Each successor
preserves bootstrap routing and advances its revision by one. Writer or
producer changes require a new epoch, and every new epoch needs one matching
activation. The inspection reports evidence for the selected group and replica.
Part transfer, fencing, map adoption and retirement have separate lifecycles.

The [storectl placement usage](../../tool/storectl/README.md#inspect-native-placement)
describes the offline entry points.
