# Select range annotations for possible non-counters

A backend advertises `range-rate-info` in `X-Prom-Select-Capabilities` and
the hex Ed25519 public key in `X-Prom-Select-Range-Public-Key`. Its Select
capabilities document also carries `range_rate_info` and `range_public_key`.
Clients can then send optional varint field 29 with value 1 in a v4 mode-3
Select. The field applies to `rate` and `increase` with an explicit positive
`__name__` matcher. Leave it absent to use the original request, response
body, signature and decline rules.

For an acknowledged offer, `X-Prom-Select-Range-Rate-Info` has one value per
distinct source name that produced a float point and lacks a counter suffix.
Values are unpadded URL-safe base64 of the UTF-8 names in lexical name order.
The headers together use at most 8 KiB. An empty list requires no header.

The normal Select range signature covers this list when field 29 is set.
After the source counts and before the rows, hash the number of names and
then each name's byte length and raw bytes. Integers are little-endian uint64,
as in the existing range digest. The signature still covers the canonical
request, including field 29, and the decoded result rows. Verify it against
the key learned from the backend before consuming the rows or names.

The caller associates each name with its original matrix selector and emits
PromQL's possible-non-counter info at evaluation time. The backend returns
an ordinary Select if it cannot prove the float result, the name or the
bounded metadata.
