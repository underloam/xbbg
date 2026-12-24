package io.github.underloam.xbbg.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.underloam.xbbg.Blp;
import io.github.underloam.xbbg.BlpapiNotFoundException;
import io.github.underloam.xbbg.LogLevel;
import io.github.underloam.xbbg.Xbbg;
import io.github.underloam.xbbg.ext.AuctionFields;
import io.github.underloam.xbbg.ext.Ext;
import io.github.underloam.xbbg.ext.ImbalanceSide;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

/**
 * What works on a machine without a Bloomberg runtime: every call that never reaches Bloomberg.
 *
 * <p>Each case runs in a fresh JVM whose explicit runtime location is an empty directory. An
 * explicit location is authoritative, so a runtime installed on the test machine is never found.
 */
class WithoutRuntimeNativeTest {
  @BeforeAll
  static void natives() {
    NativeTestSupport.assumeStaged("xbbg_jni");
  }

  @Test
  void onlyCallsThatReachBloombergNeedARuntime(@TempDir Path scratch) throws Exception {
    run(HelpersThenBloomberg.class, scratch);
  }

  @Test
  void helpersAndBloombergCallsMayRaceForTheFirstLoad(@TempDir Path scratch) throws Exception {
    run(RacingFirstCalls.class, scratch);
  }

  private static void run(Class<?> probe, Path scratch) throws Exception {
    Path noRuntime = Files.createDirectory(scratch.resolve("no-runtime"));
    FreshJvm.run(
        probe,
        scratch.resolve("cache"),
        Collections.singletonList("-D" + BlpapiLocator.PATH_PROPERTY + "=" + noRuntime),
        noRuntime.toString());
  }

  /** Helpers first, then calls that need Bloomberg, then helpers again. */
  public static final class HelpersThenBloomberg {
    public static void main(String[] args) throws Exception {
      Path noRuntime = Paths.get(args[0]);
      callHelpers();
      assertFalse(NativeLibraries.isLoaded(), "a helper must not count as a loaded runtime");
      assertNull(NativeLibraries.loadedBlpapi());

      assertRefused("-D" + BlpapiLocator.PATH_PROPERTY, noRuntime);
      callHelpers();

      // Neither a helper nor a failed load freezes the settings, and the next load uses them.
      Path other = noRuntime.resolveSibling("another-location");
      Xbbg.setSdkSource(null);
      Xbbg.setSdkPath(other);
      assertRefused("Xbbg.setSdkPath", other);
      assertFalse(NativeLibraries.isLoaded());
    }

    /** One call through every native entry point that needs no runtime, and the constants. */
    private static void callHelpers() throws Exception {
      assertFalse(Xbbg.nativeVersion().isEmpty());
      Xbbg.setLogLevel(LogLevel.ERROR);
      assertEquals(LogLevel.ERROR, Xbbg.getLogLevel());

      assertEquals(LocalDate.of(2024, 1, 15), Ext.parseDate("20240115"));
      assertEquals("ES", Ext.parseTicker("ES1 Index").prefix());
      assertTrue(Ext.isSpecificContract("ESH24 Index"));
      Ext.validateGenericTicker("ES1 Index");
      assertEquals(
          "get(id_isin, weights, id().position) for(holdings('SPY US Equity'))",
          Ext.buildEtfHoldingsQuery("SPY"));
      byte[] wide =
          Files.readAllBytes(
              Paths.get(
                  WithoutRuntimeNativeTest.class.getResource("sample-stream.arrows").toURI()));
      assertFalse(Ext.isLongFormat(wide));

      assertEquals(Arrays.asList("BID", "ASK", "BID_SIZE", "ASK_SIZE"), AuctionFields.quotes());
      assertEquals(Optional.of(ImbalanceSide.BUY), AuctionFields.imbalanceSide("BUY"));
    }

    /** Every way to reach Bloomberg fails, naming the refused location and what set it. */
    private static void assertRefused(String setting, Path location) {
      List<Executable> calls =
          Arrays.asList(
              Xbbg::sdkVersion,
              () -> Xbbg.await(Xbbg.connect()),
              () -> Xbbg.await(Blp.bdp("IBM US Equity", "PX_LAST")));
      for (Executable call : calls) {
        String message = assertThrows(BlpapiNotFoundException.class, call).getMessage();
        assertTrue(message.contains("\n  - " + location + " (explicit: "), message);
        assertTrue(message.contains(setting + " names the runtime to use"), message);
      }
    }
  }

  /** Threads that make their first call at once, half of them needing a runtime. */
  public static final class RacingFirstCalls {
    private static final int PAIRS = 8;

    public static void main(String[] args) throws Exception {
      ExecutorService threads = Executors.newFixedThreadPool(2 * PAIRS);
      try {
        CyclicBarrier start = new CyclicBarrier(2 * PAIRS);
        List<Future<?>> calls = new ArrayList<Future<?>>();
        for (int i = 0; i < PAIRS; i++) {
          calls.add(
              threads.submit(() -> {
                start.await();
                return Ext.parseTicker("ES1 Index");
              }));
          calls.add(
              threads.submit(() -> {
                start.await();
                return assertThrows(
                    BlpapiNotFoundException.class, () -> Xbbg.await(Xbbg.connect()));
              }));
        }
        for (Future<?> call : calls) {
          call.get(30, TimeUnit.SECONDS);
        }
      } finally {
        threads.shutdownNow();
      }
      assertFalse(NativeLibraries.isLoaded());
    }
  }
}
