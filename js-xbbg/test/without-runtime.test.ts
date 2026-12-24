import type * as Core from '../src/index';

const NOT_FOUND = 'no Bloomberg runtime library could be found or loaded';

const addon = vi.hoisted(() => ({
  connect: vi.fn<() => Promise<object>>(),
  construct: vi.fn<() => object>(),
  loadSdk: vi.fn<() => object>(),
  loadSdkAsync: vi.fn<() => Promise<object>>(),
}));

// The addon as it behaves on a machine without Bloomberg: it loads, and its runtime search fails.
vi.mock(import('node:module'), async (importOriginal) => {
  const actual = await importOriginal();
  const nativeAddon = {
    JsEngine: Object.assign(addon.construct, {
      connect: addon.connect,
      connectWithConfig: addon.connect,
      withConfig: addon.construct,
    }),
    extAuctionFieldGroup: (name: string) => [name],
    extAuctionZeroPriceFields: () => ['THEO_PRICE'],
    extImbalanceSide: () => 'buy',
    extParseTicker: () => ({ prefix: 'ES' }),
    getLogLevel: () => 'warn',
    loadSdk: addon.loadSdk,
    loadSdkAsync: addon.loadSdkAsync,
    planRequest: () => '{}',
    setLogLevel: () => undefined,
  };
  return {
    ...actual,
    createRequire: (...args: Parameters<typeof actual.createRequire>) =>
      new Proxy(actual.createRequire(...args), {
        apply(target, thisArgument, argumentsList): unknown {
          return String(argumentsList[0]).endsWith('napi_xbbg.node')
            ? nativeAddon
            : Reflect.apply(target, thisArgument, argumentsList);
        },
      }),
  };
});

vi.mock(import('../src/native/resolve-native.js'), () => ({
  resolveNativeAddon: () => ({
    binaryPath: 'napi_xbbg.node',
    key: 'test',
    packageName: '@xbbg/core-test',
  }),
}));

describe('@xbbg/core without a Bloomberg runtime', () => {
  let core: typeof Core;

  beforeEach(async () => {
    vi.resetAllMocks();
    addon.loadSdk.mockImplementation(() => {
      throw new Error(NOT_FOUND);
    });
    addon.loadSdkAsync.mockRejectedValue(new Error(NOT_FOUND));
    // Not a static import: each test needs a package that has not loaded a runtime yet.
    vi.resetModules();
    core = await import('../src/index.js');
  });

  it('imports, and runs what never calls Bloomberg, without looking for one', () => {
    expect(core.AuctionFields.default).toStrictEqual(['default']);
    expect(core.imbalanceSide('B')).toBe('buy');
    expect(core.ext.parseTicker('ES1 Index')).toStrictEqual({ prefix: 'ES' });
    expect(core.ovr({ EQY_FUND_CRNCY: 'EUR' }).toObject()).toStrictEqual({ EQY_FUND_CRNCY: 'EUR' });
    expect(core.configure({ host: 'localhost' })).toStrictEqual({ host: 'localhost' });
    expect(core.getLogLevel()).toBe('warn');

    expect(addon.loadSdk).not.toHaveBeenCalled();
    expect(addon.loadSdkAsync).not.toHaveBeenCalled();
  });

  it('reports the refused locations wherever an engine would start, and starts none', async () => {
    await expect(core.connect()).rejects.toThrow(NOT_FOUND);
    await expect(core.blp.abdp('TEST Equity', 'LAST')).rejects.toThrow(NOT_FOUND);
    expect(() => new core.Engine()).toThrow(NOT_FOUND);
    expect(() => core.Engine.withConfig()).toThrow(NOT_FOUND);

    expect(addon.connect).not.toHaveBeenCalled();
    expect(addon.construct).not.toHaveBeenCalled();
  });

  it('searches again after a failure, once for concurrent connections, and not after a success', async () => {
    await expect(core.connect()).rejects.toThrow(NOT_FOUND);
    expect(addon.loadSdkAsync).toHaveBeenCalledTimes(1);

    addon.loadSdkAsync.mockResolvedValue({ path: 'synthetic-runtime' });
    addon.connect.mockResolvedValue({});
    await Promise.all([core.connect(), core.connect({ host: 'localhost' })]);
    await core.connect();

    expect(addon.loadSdkAsync).toHaveBeenCalledTimes(2);
    expect(addon.connect).toHaveBeenCalledTimes(3);
  });
});
