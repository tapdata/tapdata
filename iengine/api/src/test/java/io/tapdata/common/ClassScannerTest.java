package io.tapdata.common;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.DynamicType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClassScannerTest {

    @Test
    void findMatchComponentsShouldSkipOptionalTestSupportClassWithMissingDependency() throws Exception {
        String pkg = "io.tapdata.testsupport.scannerfixture";
        String validName = pkg + ".ValidTarget";
        String brokenName = pkg + ".BrokenTarget";
        String missingSuperName = pkg + ".MissingParent";

        Path testClassesRoot = Paths.get(
                ClassScannerTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path fixtureDir = testClassesRoot.resolve(pkg.replace('.', '/'));
        Files.createDirectories(fixtureDir);

        try {
            byte[] validBytes = new ByteBuddy()
                    .subclass(Object.class)
                    .name(validName)
                    .make()
                    .getBytes();
            Files.write(fixtureDir.resolve("ValidTarget.class"), validBytes);

            DynamicType.Unloaded<?> missingSuper = new ByteBuddy()
                    .subclass(Object.class)
                    .name(missingSuperName)
                    .make();
            byte[] brokenBytes = new ByteBuddy()
                    .subclass(missingSuper.getTypeDescription())
                    .name(brokenName)
                    .make()
                    .getBytes();
            Files.write(fixtureDir.resolve("BrokenTarget.class"), brokenBytes);

            assertThrows(NoClassDefFoundError.class, () -> Class.forName(brokenName));

            Set<Class<?>> matched = ClassScanner.findMatchComponents(pkg + ".");

            assertTrue(matched.stream().anyMatch(c -> validName.equals(c.getName())),
                    "Valid class should be loaded by ClassScanner");
            assertFalse(matched.stream().anyMatch(c -> brokenName.equals(c.getName())),
                    "Optional test-support class with missing dependency should be skipped without failing scan");
        } finally {
            deleteRecursively(fixtureDir);
        }
    }

    @Test
    void findMatchComponentsShouldPropagateNoClassDefFoundErrorForProductionClass() throws Exception {
        String pkg = "io.tapdata.common.scannerfixture";
        String brokenName = pkg + ".BrokenProdTarget";
        String missingSuperName = pkg + ".MissingProdParent";

        Path testClassesRoot = Paths.get(
                ClassScannerTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path fixtureDir = testClassesRoot.resolve(pkg.replace('.', '/'));
        Files.createDirectories(fixtureDir);

        try {
            DynamicType.Unloaded<?> missingSuper = new ByteBuddy()
                    .subclass(Object.class)
                    .name(missingSuperName)
                    .make();
            byte[] brokenBytes = new ByteBuddy()
                    .subclass(missingSuper.getTypeDescription())
                    .name(brokenName)
                    .make()
                    .getBytes();
            Files.write(fixtureDir.resolve("BrokenProdTarget.class"), brokenBytes);

            assertThrows(NoClassDefFoundError.class, () -> ClassScanner.findMatchComponents(pkg + "."));
        } finally {
            deleteRecursively(fixtureDir);
        }
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                }
            });
        }
    }
}
