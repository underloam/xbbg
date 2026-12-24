<!-- markdownlint-disable MD033 MD041 -->
<div align="center">

<a href="https://xbbg.org/javascript/">
  <img src="https://raw.githubusercontent.com/underloam/xbbg/main/.github/assets/readme-hero-flat.svg" alt="xbbg banner" width="100%">
</a>

[![TypeScript](https://xbbg.org/badges/xbbg/javascript.svg)](https://www.npmjs.com/package/@xbbg/core)
[![CI](https://xbbg.org/badges/xbbg/ci.svg)](https://github.com/underloam/xbbg/actions/workflows/ci-rust.yml)
[![Documentation](https://xbbg.org/badges/xbbg/docs.svg)](https://xbbg.org/javascript/)
[![Discord](https://xbbg.org/badges/xbbg/discord.svg)](https://discord.gg/P34uMwgCjC)

**Links:** [Documentation](https://xbbg.org/javascript/) · [API reference](https://github.com/underloam/xbbg/blob/main/js-xbbg/REFERENCE.md) · [GitHub](https://github.com/underloam/xbbg) · [Changelog](https://github.com/underloam/xbbg/blob/main/CHANGELOG.md) · [LangGraph tools](https://www.npmjs.com/package/@xbbg/langgraph)

</div>

---

# @xbbg/core

Bloomberg data for Node.js, backed by the same Rust engine as the [`xbbg`](https://pypi.org/project/xbbg/) Python package. Requests and subscriptions run through a native N-API addon, with no HTTP hop, and return Apache Arrow tables or JSON rows.

> **Important:** `@xbbg/core` is an independent open-source project. It is not affiliated with, endorsed by, sponsored by, or approved by Bloomberg Finance L.P. or its affiliates. It does not provide Bloomberg access, credentials, entitlements, data rights, or SDK licenses; use your own under your Bloomberg agreements and policies.

## Why @xbbg/core?

- **One engine for Python and Node.** Both packages share the Rust request engine, response parsing, and typed errors, so requests behave the same in both.
- **Broad request coverage.** BDP, BDS, BDH, intraday bars and ticks, BQL, BEQS, BSRCH, BQR, and YAS, plus recipes for futures, CDX, ETFs, dividends, indices, and fixed income.
- **Real-time built for many consumers.** Subscriptions to the same security share one Bloomberg feed, `latest()` gives a current-value board, and delayed data or rejected fields raise warnings instead of failing silently.
- **Arrow-native results.** Requests return Apache Arrow tables or JSON rows, and typed formats keep dates, times, and timestamps as typed columns.
- **Every Bloomberg connection mode.** Desktop API (DAPI), B-PIPE/SAPI, ZFP, TLS, failover hosts, and SOCKS5.
- **TypeScript-first and prebuilt.** Full type definitions and native addons for macOS arm64, Linux x64 (glibc 2.28+), and Windows x64.

## Install

```bash
npm install @xbbg/core
# or
bun add @xbbg/core
```

`@xbbg/core` runs on Node.js 24+ and Bun 1.4+ servers, not in browsers. npm and Bun install the matching prebuilt addon automatically. You also need Bloomberg access (Terminal/DAPI, B-PIPE, SAPI, or ZFP) and Bloomberg's SDK runtime library on the same machine. The package imports, and its helpers run, without that library; the first connection finds it by `BLPAPI_LIB_DIR`, `BLPAPI_ROOT`, the standard Terminal folders (for example `C:\blp\DAPI` or `~/blp/DAPI`), the operating system's library search variables and system-wide installs, and finally the xbbg cache (`XBBG_CACHE_DIR`, else the per-user cache directory), read only when nothing earlier loaded; the order and the error you get when nothing loads are in [REFERENCE.md](REFERENCE.md#native-addon-and-runtime-discovery).

## Quickstart

```ts
import * as xbbg from '@xbbg/core';

xbbg.configure({ host: 'localhost', port: 8194 });

// Reference and historical data
const ref = await xbbg.blp.abdp(['AAPL US Equity', 'MSFT US Equity'], ['PX_LAST', 'SECURITY_NAME']);
const hist = await xbbg.blp.abdh(['SPX Index'], ['PX_LAST'], '2024-01-01', '2024-12-31');

// Intraday bars and ticks
const bars = await xbbg.blp.abdib('AAPL US Equity', '2024-12-02', 5);
const ticks = await xbbg.blp.abdtick(
  'AAPL US Equity',
  '2024-12-02T09:30:00',
  '2024-12-02T10:00:00',
);

// BQL omits clientContext.appName by default
const engine = await xbbg.connect({ host: 'localhost', port: 8194 });
const bql = await engine.bql("get(px_last) for('AAPL US Equity')");

// Explicitly select an authorized application context (the value here is synthetic)
const authorizedBql = await engine.bql("get(px_last) for('AAPL US Equity')", {
  appName: 'example-authorized-bql-app',
});

// Live data
const sub = await xbbg.blp.asubscribe(['AAPL US Equity'], ['LAST_PRICE', 'BID', 'ASK']);
try {
  for await (const tick of sub) {
    console.log(tick.topic, tick.get('LAST_PRICE'));
    break;
  }
} finally {
  await sub.unsubscribe();
}
```

`bqlAppName` sets an optional shared-engine default for BQL `clientContext.appName`:

```ts
xbbg.configure({ bqlAppName: 'example-bql-app' });
const bqlEngine = await xbbg.Engine.connect({ bqlAppName: 'example-bql-app' });
```

It must be non-blank when configured and is independent of `auth.appName`, which
authorizes the session identity. It does not set an SDK application identity key or
session diagnostic name. With neither a configured default nor a request override,
BQL omits `clientContext.appName`; no implicit application name is supplied.
Per-call `appName` overrides raw `kwargs: { 'clientContext.appName': '...' }`,
and either explicit request value takes precedence over `bqlAppName`.

Results name the column holding each row's security `ticker`, which collides with
Bloomberg's `TICKER` field once identifiers are case-folded. It is deprecated: the
first result that uses it emits a `DeprecationWarning` (code `XBBG_TICKER_KEY_COLUMN`),
and the next major release renames the column `security`. Switch now with
`keyColumn`:

```ts
xbbg.configure({ keyColumn: 'security' });
const securityEngine = await xbbg.Engine.connect({ keyColumn: 'security' });
```

## Connections

`configure()` and `connect()` take the same config: `host`/`port` for a local Terminal, `servers` for ordered failover, `auth` (`user`, `app`, `userapp`, `dir`, `manual`, or `token`), `tls`, `zfpRemote` for ZFP leased lines, and `socks5`.

```ts
const bpipe = await xbbg.connect({
  servers: [
    { host: 'bpipe-primary.example.com', port: 8194 },
    { host: 'bpipe-secondary.example.com', port: 8196 },
  ],
  auth: { method: 'userapp', appName: 'my-bpipe-app' },
  tls: { clientCredentials: '/secure/client.p12', trustMaterial: '/secure/trust.p7' },
});
```

TLS credentials and trust material may instead both be `Buffer`/`Uint8Array` values containing DER PKCS#12 and DER PKCS#7 data. Bytes are snapshotted before async startup, shared by session configurations, and never written to temporary files; mixed path/blob pairs and shared or detached backing buffers are rejected.

Arrow/JSON results expose Bloomberg support identifiers through `bloombergRequestId`/`bloombergRequestIds`. Request and timeout errors expose `bloomberg_request_id`/`bloomberg_request_ids`, separately from xbbg's `request_id` label. See the [reference](REFERENCE.md#bloomberg-support-requestids) for composition and metadata details.

## Subscriptions

```ts
// A board you poll: rows: false keeps current values without queuing ticks
const board = await engine.subscribe(
  ['IBM US Equity', 'MSFT US Equity'],
  ['BID', 'ASK', 'LAST_PRICE'],
  {
    rows: false,
  },
);
try {
  console.log(board.latest({ backend: 'json' })); // one row per security
} finally {
  await board.unsubscribe();
}
```

- Subscriptions to the same security within one engine share a Bloomberg feed; `addFields()` grows it with a single re-subscribe.
- `onDelayed` and `onFieldError` choose whether delayed data and fields Bloomberg rejects warn (through `process.emitWarning`), raise, or are only recorded.
- Iterate scalar ticks or call `sub.arrow()` for Apache Arrow tables. Delta subscriptions end with `BlpSubscriptionDataLossError` on upstream data loss; `rows: false` boards re-subscribe automatically.
- For on-change boards, pass `{ delivery: 'state' }` and iterate `sub.deliveries()`: batches contain full current images for changed topics, including a `valid` continuity flag. Incoming updates are conflated without a raw tick queue.
- For newest-pending deltas, pass `{ overflowPolicy: 'drop_oldest' }` and use `sub.deliveries()`. Local evictions appear in `gapBefore.droppedUpdates` as an exact `bigint`; upstream SDK loss still ends the delta stream.

Delivery envelopes retain `kind`, `data`, and optional `gapBefore` with Arrow, JSON, or Polars output: `sub.deliveries({ backend: 'json' })`. Invalid state rows have null data; upsert by `topic` and preserve `valid`. Plain scalar/Arrow reads reject advanced modes. Always close the shared subscription, or drain marked batches with `await sub.deliveries().unsubscribe(true)`. See the [delivery contract](REFERENCE.md#gap-aware-delivery-views) for recovery, conversion retries, and state options.

## Delayed data

When a session lacks real-time entitlement for an exchange, Bloomberg serves delayed data in the same response shape as real-time data. Set `onDelayed` on `bdp`, `bdh`, `bdib`, or `bdtick` to check: `'warn'` emits one `BlpDelayedDataWarning` per delayed ticker through `process.emitWarning`, `'raise'` rejects the call with `BlpRequestError`, and `'ignore'` only records the flags. Arrow and JSON results then expose `delayed`, keyed by ticker. `engine.delayStatus(tickers)` reports, per security, whether this session gets delayed data, the exchange delay, and the feed EIDs; `checkIdentity: true` also checks the identity's entitlement to those EIDs and needs an authorized identity (SAPI/B-PIPE auth or an EMRS-enrolled Desktop user).

```ts
const ref = await engine.bdp(['VOD LN Equity'], ['PX_LAST'], { onDelayed: 'warn' });
const status = await engine.delayStatus(['VOD LN Equity', 'AAPL US Equity'], { backend: 'json' });
```

## Exchange auctions and imbalance

Bloomberg publishes imbalance and auction data only on the listing where the auction runs. These helpers route each ticker or ISIN to that venue and check Bloomberg's answer before returning data.

```ts
import { AuctionFields } from '@xbbg/core';

// SPY US Equity -> SPY UP Equity, IBM US Equity -> IBM UN Equity
const venues = await engine.resolveVenues(['SPY US Equity', 'IBM US Equity']);
const snapshot = await engine.auctionSnapshot(['SPY US Equity'], {
  fields: AuctionFields.imbalance,
});
const auction = await engine.subscribeAuction(['SPY US Equity', 'IBM US Equity'], { rows: false });
```

## Recipes

Recipes wrap common Bloomberg workflows and return an Arrow table, or JSON rows with `backend: 'json'`: futures (`futTicker`, `activeFutures`, `futuresCurve`), CDX (`cdxTicker`, `activeCdx`), fixed income (`yas`, `bqr`, `preferreds`, `corporateBonds`), equities and ETFs (`indexMembers`, `etfHoldings`, `etfNavHistory`, `dividend`, `turnover`), identifiers (`resolveIsins`, `issuerIsins`), FX (`currencyConversion`), and volatility surfaces (`volSurface`).

```ts
const curve = await engine.futuresCurve('ES1 Index', { maxContracts: 6 });
const members = await engine.indexMembers('SPX Index', { asof: '20240102' });
```

Pass `returnEids: true` to `bdp`, `bds`, `bdh`, `bdib`, or `bdtick` to get Bloomberg entitlement IDs, then check them with `engine.checkEntitlements('//blp/refdata', eids)`.

## More

- [API reference](https://github.com/underloam/xbbg/blob/main/js-xbbg/REFERENCE.md): date inputs, typed results, subscription lifecycle and options, warnings, every recipe, engine configuration, and local development.
- [`@xbbg/langgraph`](https://www.npmjs.com/package/@xbbg/langgraph): LangChain and LangGraph tools built on `@xbbg/core`.
- [`xbbg` for Python](https://pypi.org/project/xbbg/) and the [Rust crates](https://crates.io/crates/xbbg_core) use the same engine.
- Releases are published from GitHub Actions with npm trusted publishing and provenance.

## License

[Apache-2.0](https://github.com/underloam/xbbg/blob/main/LICENSE)
