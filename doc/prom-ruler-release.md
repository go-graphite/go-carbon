# Ruler and Alertmanager release smoke

Run this gate from the go-carbon source checkout when qualifying a matched
`promruler` and `promalertmanager` release. The default target builds both
binaries from that checkout with the vendored dependencies, then runs the pair.

```sh
make prom-release-smoke
```

To qualify the actual release artifacts, pass the directory containing the
executables named `promruler` and `promalertmanager`. The test uses go-carbon's
storage, write receiver and Select handler from the checkout, so use the source
revision that produced the artifacts.

```sh
PROM_RELEASE_SMOKE_BIN_DIR=/path/to/release/bin make prom-release-smoke
```

The test seeds generated series over Prometheus remote write into a temporary
go-carbon v2 store. A test HTTP adapter uses the vendored PromQL engine and
go-carbon's `/prom/v1/select` handler to provide instant query and sample remote
read. The real evaluator runs two fixture groups. The test queries the recording
rule's result back and checks that it is scoped to the owner tenant. The alert
must become pending and then firing, appear as active in Alertmanager's
`/alertmanager/api/v2/alerts` API and reach the local webhook once. The test
restarts the evaluator with the same bucket and read endpoint. It checks that
the restored alert keeps its activation time to persisted second precision,
that Alertmanager receives a fresh update for the same fingerprint and that
the webhook count stays at one during the following dispatch intervals.

The rule groups and generated series live in
[`cmd/promruler/testdata/release`](../cmd/promruler/testdata/release). The
[`promalertmanager` fixture](../cmd/promalertmanager/testdata/release/alertmanager.yaml)
routes to an ephemeral loopback webhook. The test selects free loopback ports
and removes its data directories on exit.

## Activation order

1. Make the tenant's query, write and sample remote-read endpoints available.
   Use full URLs such as `https://reader.example/api/v1/query`,
   `https://writer.example/api/v1/push` and
   `https://reader.example/api/v1/read`. The read endpoint must expose the same
   tenant's `ALERTS_FOR_STATE` samples that the evaluator writes.
2. Load the tenant's Alertmanager config and start `promalertmanager serve` with
   `-bucket-dir DIR -tenants TENANT -listen 127.0.0.1:PORT` for the tested
   filesystem layout. When testing delivery, set
   `-shadow-webhook-address 127.0.0.1:RECEIVER_PORT` and use that exact HTTP host
   and port in the tenant's webhook URL. Check `GET /ready` with the tenant's
   `X-Scope-OrgID` header before starting the evaluator.
3. Load the rule groups into the tenant's rule bucket. Start
   `promruler evaluate` with `-bucket-dir DIR -tenant TENANT -query-url URL
   -write-url URL -read-url URL -notification-config FILE -listen 127.0.0.1:PORT`.
   Set `alertmanager_url` in the notification file to the Alertmanager origin
   with the `/alertmanager` prefix. Run one evaluator per tenant for this pairing
   with `-ownership` omitted. Verify the rule groups at
   `/prometheus/api/v1/rules` and watch for writeback and alert delivery before
   moving additional tenants.

The fixture uses 100 ms rule intervals, a 2 s `for` clause,
`-query-offset 0s`, `-for-grace-period 100ms` and `-resend-delay 1s`.
Keep your tenant's configured evaluation and notification timings when
activating a release.

`-ownership local` is for shadow writeback and requires notifications to be
disabled. A fleet using `-ownership s3` needs `-bucket NAME`, explicit
`-ownership-ttl` and `-ownership-max-clock-skew`, and writer-side generation
admission with `-write-ruler-generations` and a dedicated
`-write-bearer-token-file`. Alertmanager S3 mode uses `-bucket NAME` and
`-checkpoint-ownership`. Qualify those ownership and delivery paths before
activating a fleet.

## Rollback and scope

Stop the new evaluator first, restore the previous tenant's query, write and
Alertmanager routes, and start its prior evaluator only after the prior
Alertmanager is ready. Keep the rule bucket, Alertmanager checkpoints and
`ALERTS_FOR_STATE` history needed by the previous pair. Confirm that there is
one active evaluator for the tenant and verify its next writeback and delivery.

The smoke covers the local filesystem pairing and one evaluator restart with
Alertmanager kept running. Fleet routing over HTTPS, S3 ownership, peer or
checkpoint recovery, CarbonAPI frontend behavior, and real tenant rules
require separate release evidence.
