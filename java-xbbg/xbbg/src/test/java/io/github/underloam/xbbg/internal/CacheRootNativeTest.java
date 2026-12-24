package io.github.underloam.xbbg.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The Java bootstrap rules for the cache root (needed before any native library loads) must not
 * drift from the native default, because Python, Node and Java share one runtime cache.
 */
class CacheRootNativeTest {
  @BeforeAll
  static void requireProvisioner() {
    NativeTestSupport.assumeStaged("xbbg_sdk_jni");
  }

  @Test
  void bootstrapCacheRootAgreesWithTheNativeDefault() {
    Path nativeRoot = NativeSdk.defaultCacheRoot();
    Assumptions.assumeTrue(nativeRoot != null, "the native resolver found no home directory");
    String property = System.getProperty("xbbg.cache.dir");
    System.clearProperty("xbbg.cache.dir");
    try {
      assertEquals(nativeRoot.toAbsolutePath().normalize(), NativeLibraries.cacheRoot());
    } finally {
      if (property != null) {
        System.setProperty("xbbg.cache.dir", property);
      }
    }
  }
}
