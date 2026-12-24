package io.github.underloam.xbbg.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Runs a probe class in a JVM of its own. Native libraries load once per process, even when loading
 * a runtime failed, so what the first call loads can only be tested where no other test ran.
 */
public final class FreshJvm {
  private FreshJvm() {}

  /**
   * Runs {@code probe}'s {@code main} on this JVM's Java and test class path, and fails the calling
   * test with the probe's output unless it exits normally.
   *
   * @param probe the class to run; an uncaught exception, such as a failed assertion, fails it
   * @param cacheDir the probe's xbbg cache; its output goes to a {@code .log} file beside it
   * @param jvmArgs more JVM arguments, such as system properties
   * @param args the program arguments
   * @throws IOException if the JVM cannot be started or its output cannot be read
   * @throws InterruptedException if the wait is interrupted
   */
  public static void run(Class<?> probe, Path cacheDir, List<String> jvmArgs, String... args)
      throws IOException, InterruptedException {
    List<String> command = new ArrayList<String>();
    command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
    // Native access as in the test JVM itself (xbbg.nativeAccessArgs in the parent POM).
    command.add("-XX:+IgnoreUnrecognizedVMOptions");
    command.add("--enable-native-access=ALL-UNNAMED");
    command.add("-cp");
    command.add(
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
    command.add("-Dxbbg.cache.dir=" + cacheDir);
    command.addAll(jvmArgs);
    command.add(probe.getName());
    command.addAll(Arrays.asList(args));
    Path output = cacheDir.resolveSibling(cacheDir.getFileName() + ".log");
    Process process =
        new ProcessBuilder(command)
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      boolean exited = process.waitFor(60, TimeUnit.SECONDS);
      String diagnostics = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
      assertTrue(exited, () -> probe.getSimpleName() + " timed out: " + diagnostics);
      assertEquals(0, process.exitValue(), diagnostics);
    } finally {
      process.destroyForcibly();
    }
  }
}
