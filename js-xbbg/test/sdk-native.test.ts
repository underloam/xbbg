import fs from 'node:fs';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';

import type { NativeAddon } from '../src/napi';

const nativePath = path.join(__dirname, '..', 'napi_xbbg.node');
const sdkRoot = process.env.BLPAPI_ROOT ?? '';

// Every test file runs in its own process, so nothing has loaded a Bloomberg runtime yet.
// The addon is loaded directly: the package entry does not expose these functions.
describe.skipIf(!fs.existsSync(nativePath) || sdkRoot.length === 0)(
  'native Bloomberg runtime loading',
  () => {
    let native: NativeAddon;
    let scratch: string;

    beforeAll(() => {
      native = createRequire(__filename)(nativePath) as NativeAddon;
      scratch = fs.mkdtempSync(path.join(os.tmpdir(), 'xbbg-sdk-native-'));
    });

    afterAll(() => {
      fs.rmSync(scratch, { force: true, recursive: true });
    });

    test('reports nothing loaded, and never reads the function table, before a load', () => {
      expect(native.loadedSdk()).toBeNull();
      expect(native.sdkVersion()).toBeNull();
    });

    test('lists the candidates BLPAPI_ROOT yields without loading anything', () => {
      const located = native.locateSdk({ env: { BLPAPI_ROOT: sdkRoot } });

      expect(located.candidates.length).toBeGreaterThan(0);
      expect(located.candidates[0]).toMatchObject({ detail: 'BLPAPI_ROOT', source: 'blpapi_root' });
      expect(native.sdkVersion()).toBeNull();
    });

    test('finds a runtime placed beside the addon or in its lib/ subdirectory without rejecting an empty addon dir', () => {
      const emptyAddonDir = path.join(scratch, 'empty-addon');
      fs.mkdirSync(emptyAddonDir);
      const emptyLocated = native.locateSdk({
        env: {},
        hints: [{ dir: emptyAddonDir, label: 'addon_dir', optional: true }],
      });
      expect(emptyLocated.rejected.filter((r) => r.detail === 'addon_dir')).toStrictEqual([]);

      const realCandidate = native.locateSdk({ env: { BLPAPI_ROOT: sdkRoot } }).candidates[0];
      if (realCandidate === undefined) {
        throw new Error('expected BLPAPI_ROOT to yield at least one runtime candidate');
      }
      const libName = path.basename(realCandidate.path);

      const libSubdirAddon = path.join(scratch, 'relocatable-lib');
      fs.mkdirSync(path.join(libSubdirAddon, 'lib'), { recursive: true });
      fs.writeFileSync(path.join(libSubdirAddon, 'lib', libName), 'placeholder');
      const fromLib = native.locateSdk({
        env: {},
        hints: [{ dir: libSubdirAddon, label: 'addon_dir', optional: true }],
      });
      expect(fromLib.candidates[0]).toMatchObject({
        detail: 'addon_dir',
        path: path.join(libSubdirAddon, 'lib', libName),
        source: 'hint',
      });

      const siblingAddon = path.join(scratch, 'relocatable-sibling');
      fs.mkdirSync(siblingAddon);
      fs.writeFileSync(path.join(siblingAddon, libName), 'placeholder');
      const fromSibling = native.locateSdk({
        env: {},
        hints: [{ dir: siblingAddon, label: 'addon_dir', optional: true }],
      });
      expect(fromSibling.candidates[0]).toMatchObject({
        detail: 'addon_dir',
        path: path.join(siblingAddon, libName),
        source: 'hint',
      });
    });

    test('refuses an unknown request field', () => {
      expect(() => native.loadSdk({ bogus: true } as never)).toThrow(/bogus/u);
    });

    test('loads from BLPAPI_ROOT in the request, skipping a directory that holds no runtime', () => {
      const emptyDir = path.join(scratch, 'empty');
      fs.mkdirSync(emptyDir);

      const loaded = native.loadSdk({ env: { BLPAPI_LIB_DIR: emptyDir, BLPAPI_ROOT: sdkRoot } });

      expect(loaded.source).toBe('blpapi_root');
      expect(loaded.detail).toBe('BLPAPI_ROOT');
      expect(path.isAbsolute(loaded.path)).toBeTruthy();
      expect(loaded.version).toMatch(/^\d+\.\d+\.\d+\.\d+$/u);
      expect(native.sdkVersion()).toBe(loaded.version);
    });

    test('returns the loaded runtime on every later call, whatever the request', async () => {
      const first = native.loadedSdk();
      expect(first).not.toBeNull();
      expect(native.loadSdk()).toStrictEqual(first);
      await expect(native.loadSdkAsync()).resolves.toStrictEqual(first);
      expect(
        native.loadSdk({ env: { BLPAPI_LIB_DIR: path.join(scratch, 'elsewhere') } }),
      ).toStrictEqual(first);
    });
  },
);
