import type {
  AdminStatus,
  CdxTickerInfo,
  EngineConfig,
  EntitlementReport,
  ExchangeInfoResult,
  ExchangeOverrideInput,
  FeedInfo,
  FieldInfo,
  FuturesCandidate,
  FxPairInfo,
  KeyColumn,
  MarketRule,
  RequestInput,
  SeatType,
  ServiceStatus,
  SessionConnections,
  SessionStatus,
  SessionWindowsInfo,
  StringPair,
  SubscriptionEvent,
  SubscriptionDeliveryMode,
  SubscriptionGap,
  SubscriptionFailure,
  SubscriptionStats,
  SubscriptionStatus,
  TickerParts,
  TimeRange,
  TopicState,
} from './types';

export type NativeArrowColumnType =
  | 'bool'
  | 'binary'
  | 'date32'
  | 'date64'
  | 'float32'
  | 'float64'
  | 'int8'
  | 'int16'
  | 'int32'
  | 'int64'
  | 'large_binary'
  | 'large_utf8'
  | 'null'
  | 'time32_ms'
  | 'time32_s'
  | 'time64_us'
  | 'time64_ns'
  | 'timestamp_ms'
  | 'timestamp_ns'
  | 'timestamp_s'
  | 'timestamp_us'
  | 'uint8'
  | 'uint16'
  | 'uint32'
  | 'uint64'
  | 'utf8';

export interface NativeArrowColumn {
  readonly name: string;
  readonly type: NativeArrowColumnType;
  readonly nullable: boolean;
  readonly length: number;
  readonly nullCount: number;
  readonly timezone?: string;
  readonly data?: Buffer;
  readonly offsets?: Buffer;
  readonly nullBitmap?: Buffer;
}

export interface NativeArrowZeroCopyBatch {
  readonly kind: 'zeroCopy';
  readonly numRows: number;
  readonly columns: NativeArrowColumn[];
  readonly metadata: Record<string, string>;
}

/** One Arrow IPC file (Feather v2) encoded natively for readers such as nodejs-polars. */
export interface NativeArrowIpcFile {
  readonly kind: 'ipcFile';
  readonly ipc: Buffer;
  /** The schema metadata, so JS never parses the IPC to read it. */
  readonly metadata: Record<string, string>;
}

/**
 * Scalar subscription batches are columnar. Row r owns positions
 * rowOffsets[r]..rowOffsets[r + 1] of fieldIndices/values, in update order. A position
 * marks a present field and null an explicit clear; absent fields have no position.
 * Native code resolves each value once under its layout kind: boolean, number (i32,
 * f64, and date32 as days since the epoch), string, or bigint (i64/time64_us/
 * timestamp_us). A payload that does not match its kind is null.
 */
export type NativeSubscriptionFieldKind =
  | 'unknown'
  | 'bool'
  | 'i32'
  | 'i64'
  | 'f64'
  | 'str'
  | 'date32'
  | 'time64_us'
  | 'timestamp_us';

export interface NativeSubscriptionLayout {
  readonly version: number;
  readonly fields: readonly string[];
  readonly kinds: readonly NativeSubscriptionFieldKind[];
}

export type NativeSubscriptionValue = null | boolean | number | string | bigint;

export interface NativeSubscriptionUpdateBatch {
  readonly kind: 'batch';
  readonly layout?: NativeSubscriptionLayout;
  /** Every row in a batch shares this layout. */
  readonly layoutVersion: number;
  readonly topics: readonly string[];
  readonly timestampsUs: Float64Array;
  readonly rowOffsets: Uint32Array;
  readonly fieldIndices: Uint16Array;
  readonly values: readonly NativeSubscriptionValue[];
}

export interface NativeSubscriptionDelivery<TData = NativeArrowZeroCopyBatch> {
  readonly kind: SubscriptionDeliveryMode;
  readonly data: TData;
  readonly gapBefore?: SubscriptionGap;
}

export interface NativeSubscriptionPublication {
  /** False means close won and the native source was rolled back. */
  commit(): boolean;
  rollback(): void;
}

export type NativeSubscriptionDeliveryReceipt<T> = NativeSubscriptionPublication &
  ({ readonly kind: 'delivery'; readonly value: T } | { readonly kind: 'error' });

export interface NativeSubscription {
  nextUpdates(maxItems?: number, maxWaitMs?: number): Promise<NativeSubscriptionUpdateBatch | null>;
  nextArrowBatch(maxRows?: number, maxWaitMs?: number): Promise<NativeArrowZeroCopyBatch | null>;
  nextDelivery<T = NativeSubscriptionDelivery>(
    maxRows?: number,
    maxWaitMs?: number,
    project?: (delivery: NativeSubscriptionDelivery) => T,
  ): Promise<NativeSubscriptionDeliveryReceipt<T> | null>;
  /** Like nextDelivery, but `data` is one Arrow IPC file for nodejs-polars. */
  nextIpcFileDelivery<T>(
    maxRows: number | undefined,
    maxWaitMs: number | undefined,
    project: (delivery: NativeSubscriptionDelivery<NativeArrowIpcFile>) => T,
  ): Promise<NativeSubscriptionDeliveryReceipt<T> | null>;
  add(tickers: readonly string[], aliases?: Readonly<Record<string, string>>): Promise<void>;
  addFields(fields: readonly string[]): Promise<void>;
  latest(): NativeArrowZeroCopyBatch;
  takeWarnings(): SubscriptionEvent[];
  signalClosing(): void;
  remove(tickers: readonly string[]): Promise<void>;
  unsubscribe(drain: boolean): Promise<NativeSubscriptionUpdateBatch[] | null>;
  unsubscribeArrow(drain: boolean): Promise<NativeArrowZeroCopyBatch[] | null>;
  unsubscribeDeliveries<T = NativeSubscriptionDelivery>(
    drain: boolean,
    project?: (delivery: NativeSubscriptionDelivery) => T,
  ): Promise<T[] | null>;
  unsubscribeIpcFileDeliveries<T>(
    drain: boolean,
    project: (delivery: NativeSubscriptionDelivery<NativeArrowIpcFile>) => T,
  ): Promise<T[] | null>;
  readonly tickers: string[];
  readonly fields: string[];
  readonly deliversRows: boolean;
  readonly delivery: SubscriptionDeliveryMode;
  readonly requiresDeliveries: boolean;
  readonly isActive: boolean;
  readonly stats: SubscriptionStats;
  readonly status: SubscriptionStatus;
  readonly events: SubscriptionEvent[];
  readonly failures: SubscriptionFailure[];
  readonly failedTickers: string[];
  readonly topicStates: Record<string, TopicState>;
  readonly fieldErrors: Record<string, Record<string, string>>;
  readonly sessionStatus: SessionStatus;
  readonly serviceStatus: Record<string, ServiceStatus>;
  readonly adminStatus: AdminStatus;
}

export interface NativeEngine {
  /** Name of the result column holding each row's security. */
  readonly keyColumn: KeyColumn;
  request(params: RequestInput): Promise<NativeArrowZeroCopyBatch>;
  requestRaw(params: RequestInput): Promise<Buffer>;
  /** File-format IPC for nodejs-polars `readIPC`; `requestRaw` keeps the stream format. */
  requestIpcFile(params: RequestInput): Promise<NativeArrowIpcFile>;
  seatType(): Promise<SeatType>;
  checkEntitlements(service: string, eids: readonly number[]): Promise<EntitlementReport>;
  identityIsAuthorized(service: string): Promise<boolean>;
  resolveFieldTypes(
    fields: readonly string[],
    overrides: readonly StringPair[] | undefined,
    defaultType: string,
  ): Promise<StringPair[]>;
  getFieldInfo(field: string): FieldInfo | null;
  clearFieldCache(): void;
  saveFieldCache(): void;
  validateFields(fields: readonly string[]): Promise<string[]>;
  isFieldValidationEnabled(): boolean;
  getSchema(service: string): Promise<string>;
  getOperation(service: string, operation: string): Promise<string>;
  listOperations(service: string): Promise<string[]>;
  getCachedSchema(service: string): string | null;
  invalidateSchema(service: string): void;
  clearSchemaCache(): void;
  listCachedSchemas(): string[];
  getEnumValues(service: string, operation: string, element: string): Promise<string[] | null>;
  listValidElements(service: string, operation: string): Promise<string[] | null>;
  /** Host `SubscribeArgs` JSON: `{service?, tickers, fields, rawOptions?, options?}`. */
  subscribe(args: string): Promise<NativeSubscription>;
  /** Host `AuctionSubscribeArgs` JSON: `{securities, pcsOverrides?, streamAuction?, options?}`. */
  subscribeAuction(args: string): Promise<NativeSubscription>;
  /** Host `EtfInavSubscribeArgs` JSON: `{tickers, options?}`. */
  subscribeEtfInav(args: string): Promise<NativeSubscription>;
  subscriptionFeeds(): FeedInfo[];
  connections(): SessionConnections[];
  signalShutdown(): void;
  isAvailable(): boolean;

  // Recipes
  recipeBqr(
    ticker: string,
    startDatetime: string | undefined,
    endDatetime: string | undefined,
    eventTypes: readonly string[] | null,
    includeBrokerCodes: boolean,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeYas(
    tickers: readonly string[],
    fields: readonly string[],
    settleDt: string | undefined,
    yieldType: number | undefined,
    spread: number | undefined,
    yieldVal: number | undefined,
    price: number | undefined,
    benchmark: string | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipePreferreds(
    equityTicker: string,
    fields: readonly string[] | null,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeCorporateBonds(
    ticker: string,
    ccy: string | undefined,
    fields: readonly string[] | null,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeFutTicker(
    genTicker: string,
    dt: string,
    freq: string | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeActiveFutures(
    genTicker: string,
    dt: string,
    freq: string | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeFuturesCurve(
    genTicker: string,
    asof: string | undefined,
    chainField: string | undefined,
    fields: readonly string[] | null,
    maxContracts: number | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeCdxTicker(
    genTicker: string,
    dt: string,
    versionless?: boolean,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeActiveCdx(
    genTicker: string,
    dt: string,
    lookbackDays: number | undefined,
    versionless?: boolean,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeDividend(
    tickers: readonly string[],
    startDate: string,
    endDate: string,
    dvdType: string | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeDividendYield(
    tickers: readonly string[],
    startDate: string,
    endDate: string,
    dividendTypes: readonly string[] | null,
    windowDays: number | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeTurnover(
    tickers: readonly string[],
    startDate: string,
    endDate: string,
    ccy: string | undefined,
    factor: number | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeEtfHoldings(
    etfTicker: string,
    fields: readonly string[] | null,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeVolSurface(
    tickers: readonly string[],
    startDate: string,
    endDate: string,
    presets: readonly string[] | null,
    fieldSpecs: readonly string[] | null,
    asDecimal: boolean | undefined,
    includeDerived: boolean | undefined,
    riskFreeRate: number | undefined,
    dividendYieldField: string | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeIndexMembers(
    index: string,
    field: string | undefined,
    asof: string | undefined,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeResolveIsins(isins: readonly string[]): Promise<NativeArrowZeroCopyBatch>;
  recipeResolveVenues(
    securities: readonly string[],
    pcsOverrides?: Readonly<Record<string, string>>,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeAuctionSnapshot(
    securities: readonly string[],
    fields?: readonly string[],
    pcsOverrides?: Readonly<Record<string, string>>,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeDelayStatus(
    securities: readonly string[],
    checkIdentity?: boolean,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeIssuerIsins(bondIsins: readonly string[]): Promise<NativeArrowZeroCopyBatch>;
  recipeEtfNavRelationships(tickers: readonly string[]): Promise<NativeArrowZeroCopyBatch>;
  recipeEtfNavSnapshot(tickers: readonly string[]): Promise<NativeArrowZeroCopyBatch>;
  recipeEtfNavHistory(
    tickers: readonly string[],
    startDate: string,
    endDate: string,
  ): Promise<NativeArrowZeroCopyBatch>;
  recipeCurrencyConversion(
    ticker: string,
    targetCcy: string,
    startDate: string,
    endDate: string,
  ): Promise<NativeArrowZeroCopyBatch>;
}

export interface NativeEngineConstructor {
  new (host: string, port: number): NativeEngine;
  withConfig(config: EngineConfig): NativeEngine;
  /** Async factory: engine startup runs off the JS thread. */
  connect(host?: string, port?: number): Promise<NativeEngine>;
  /** Async factory from a full configuration. */
  connectWithConfig(config: EngineConfig): Promise<NativeEngine>;
}

/**
 * What a runtime was found by. `system` is the operating system's own library search: only a
 * load finds its file, so it names a loaded runtime or a refusal, never a listed candidate.
 */
export type SdkSourceKind =
  | 'explicit'
  | 'blpapi_lib_dir'
  | 'blpapi_root'
  | 'dev_sdk_root'
  | 'vendored'
  | 'hint'
  | 'terminal'
  | 'search_path'
  | 'system'
  | 'cache';

/** The host's side of the Bloomberg runtime search; every field is optional. */
export interface SdkLocateRequest {
  /** A runtime directory or library file that outranks every other rule. */
  explicit?: string;
  /** Host-only directories tried after the vendored SDK, in order. */
  hints?: readonly { label: string; dir: string; optional?: boolean }[];
  /** The host's view of the environment; omitted means the operating system's. */
  env?: Readonly<Record<string, string>>;
  /** Overrides `XBBG_CACHE_DIR` and the default cache location. */
  cacheRoot?: string;
  /** A development checkout: enables `<repo>/vendor/blpapi-sdk/<newest>`. */
  repoRoot?: string;
  /**
   * Leave out the operating system's own library search, which follows the process's real
   * environment whatever `env` says.
   */
  skipSystem?: boolean;
  /** Optional provisioning source spec (overrides `XBBG_SDK_SOURCE`). */
  sdkSource?: string;
  /** Optional provisioning version (overrides `XBBG_SDK_VERSION`). */
  sdkVersion?: string;
}

/** One verified Bloomberg runtime installed in the shared xbbg cache. */
export interface ProvisionSdkResult {
  readonly version: string;
  readonly platform: string;
  readonly libraryPath: string;
  readonly licensePaths: readonly string[];
  readonly source: string;
  readonly artifactUrl: string;
  readonly artifactSha256: string;
  readonly libSha256: string;
  readonly cacheHit: boolean;
}

/** Output of the shared `xbbg-sdk` CLI runner. */
export interface SdkCliOutput {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

/** A runtime the search order found. */
export interface SdkCandidate {
  path: string;
  source: SdkSourceKind;
  /** The environment variable, hint label, Terminal root or cache install directory. */
  detail: string;
  version?: string | null;
}

/** A candidate that was refused, and why. */
export interface SdkRejected {
  path: string;
  source: SdkSourceKind;
  detail: string;
  reason: string;
}

export interface LocatedSdk {
  candidates: SdkCandidate[];
  rejected: SdkRejected[];
}

/** The runtime loaded into the process. */
export interface LoadedSdk {
  path: string;
  source: SdkSourceKind;
  detail: string;
  /** `major.minor.patch.build`. */
  version: string;
  /** Candidates tried and refused before this one. */
  rejected: SdkRejected[];
}

export interface NativeAddon {
  JsEngine: NativeEngineConstructor;
  setLogLevel: (level: string) => void;
  getLogLevel: () => string;

  // Bloomberg runtime: the shared search order (crates/xbbg-sdk) and the loader.
  /** Find a runtime and load it into the process; throws with every refusal listed. */
  loadSdk: (request?: SdkLocateRequest) => LoadedSdk;
  /** `loadSdk` off the JS thread, where it can include a download. */
  loadSdkAsync: (request?: SdkLocateRequest) => Promise<LoadedSdk>;
  /** List the candidates the search order finds, without loading anything. */
  locateSdk: (request?: SdkLocateRequest) => LocatedSdk;
  /** The runtime this process loaded, or null before one is loaded. */
  loadedSdk: () => LoadedSdk | null;
  /** The loaded runtime's `major.minor.patch.build`, or null before one is loaded. */
  sdkVersion: () => string | null;
  /** Download, verify and install a Bloomberg runtime into the shared xbbg cache. */
  provisionSdk?: (optionsJson: string) => Promise<ProvisionSdkResult>;
  /** List verified Bloomberg runtime installs in the shared xbbg cache. */
  installedSdks?: (cacheDir?: string, platform?: string) => ProvisionSdkResult[];
  /** Default shared xbbg cache root directory, or null when no home directory is known. */
  defaultSdkCacheDir?: () => string | null;
  /** Bloomberg's public PyPI simple index URL. */
  sdkBloombergPypiIndex?: () => string;
  /** Run the shared `xbbg-sdk` CLI command. */
  runSdkCli?: (prog: string, args: string[], env?: Record<string, string>) => SdkCliOutput;

  /**
   * Plan a typed request (`bdp`, `bdh`, `bta`, ...) with the host planner. `args` is the
   * planner's JSON argument object; returns the planned `RequestInput` as JSON.
   */
  planRequest: (method: string, args: string) => string;

  // Auction utilities
  extAuctionFieldGroup: (name: string) => string[] | null;
  extAuctionZeroPriceFields: () => string[];
  extImbalanceSide: (code: string) => 'buy' | 'sell' | 'none' | null;

  // Date utilities
  extParseDate: (dateStr: string) => number[];
  extFmtDate: (year: number, month: number, day: number, fmt?: string) => string;

  // Pivot utilities
  extPivotToWide: (ipcBuffer: Buffer) => Buffer;
  extIsLongFormat: (ipcBuffer: Buffer) => boolean;

  // Ticker utilities
  extParseTicker: (ticker: string) => TickerParts;
  extIsSpecificContract: (ticker: string) => boolean;
  extBuildFuturesTicker: (prefix: string, monthCode: string, year: string, asset: string) => string;
  extNormalizeTickers: (tickers: readonly string[]) => string[];
  extFilterEquityTickers: (tickers: readonly string[]) => string[];

  // Futures resolution
  extGenerateFuturesCandidates: (
    genTicker: string,
    year: number,
    month: number,
    day: number,
    freq?: string,
    count?: number,
  ) => FuturesCandidate[];
  extValidateGenericTicker: (ticker: string) => void;
  extContractIndex: (genTicker: string) => number;
  extFilterCandidatesByCycle: (
    candidates: readonly FuturesCandidate[],
    cycle: string,
  ) => FuturesCandidate[];
  extFilterValidContracts: (
    contracts: readonly StringPair[],
    year: number,
    month: number,
    day: number,
  ) => string[];

  // CDX resolution
  extParseCdxTicker: (ticker: string) => CdxTickerInfo;
  extPreviousCdxSeries: (ticker: string) => string | null;
  extCdxGenToSpecific: (genTicker: string, series: number) => string;

  // Currency utilities
  extBuildFxPair: (fromCcy: string, toCcy: string) => FxPairInfo;
  extSameCurrency: (ccy1: string, ccy2: string) => boolean;
  extCurrenciesNeedingConversion: (currencies: readonly string[], target: string) => string[];

  // Column renaming
  extRenameDividendColumns: (columns: readonly string[]) => StringPair[];
  extRenameEtfColumns: (columns: readonly string[]) => StringPair[];

  // Constants
  extGetMonthCode: (monthName: string) => string | null;
  extGetMonthName: (code: string) => string | null;
  extGetFuturesMonths: () => StringPair[];
  extGetDvdType: (typ: string) => string | null;
  extGetDvdTypes: () => StringPair[];
  extGetDvdCols: () => StringPair[];
  extGetEtfCols: () => StringPair[];

  // Fixed income / YAS
  extBuildYasOverrides: (
    settleDt?: string,
    yieldType?: number,
    spread?: number,
    yieldVal?: number,
    price?: number,
    benchmark?: string,
  ) => StringPair[];

  // Earnings utilities
  extBuildEarningHeaderRename: (
    headerRow: readonly StringPair[],
    dataColumns: readonly string[],
  ) => StringPair[];
  extCalculateLevelPercentages: (
    values: readonly (number | null)[],
    levels: readonly (number | null)[],
  ) => (number | null)[];

  // BQL query builders
  extBuildPreferredsQuery: (equityTicker: string, extraFields?: readonly string[]) => string;
  extBuildCorporateBondsQuery: (
    ticker: string,
    ccy?: string,
    extraFields?: readonly string[],
  ) => string;
  extBuildEtfHoldingsQuery: (etfTicker: string, extraFields?: readonly string[]) => string;

  // DateTime defaults
  extDefaultTurnoverDates: (startDate?: string, endDate?: string) => TimeRange;
  extDefaultBqrDatetimes: (startDatetime?: string, endDatetime?: string) => TimeRange;

  // Markets — sessions & timezone
  extDeriveSessions: (
    dayStart: string,
    dayEnd: string,
    mic?: string,
    exchCode?: string,
  ) => SessionWindowsInfo;
  extGetMarketRule: (mic?: string, exchCode?: string) => MarketRule | null;
  extInferTimezone: (countryIso: string) => string | null;
  extSetExchangeOverride: (ticker: string, input: ExchangeOverrideInput) => void;
  extGetExchangeOverride: (ticker: string) => ExchangeInfoResult | null;
  extClearExchangeOverride: (ticker?: string) => void;
  extListExchangeOverrides: () => ExchangeInfoResult[];
  extSessionTimesToUtc: (
    startTime: string,
    endTime: string,
    exchangeTz: string,
    date: string,
  ) => TimeRange;
}
