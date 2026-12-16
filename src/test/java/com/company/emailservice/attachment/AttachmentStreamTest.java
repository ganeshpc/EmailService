package com.company.emailservice.attachment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.company.emailservice.failure.AttachmentTooLargeException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

/**
 * The copy loop never holds an attachment on the heap.
 *
 * <p>Scenario: several multi-megabyte streams are copied at once, each from a
 * generator that itself holds no file-sized array. Expected: each temp file has
 * the right bytes, the only array the copy allocates is the 8 KB buffer, and the
 * heap does not grow by the sum of the file sizes.
 */
class AttachmentStreamTest {

    private static final long SIZE = 8_000_000L;

    /**
     * Scenario: four 8 MB copies run together.
     * Expected: files match a streaming SHA-256 of 8 MB of the letter a, and used
     * heap after a GC grew by less than 12 MB (the four files would be 32 MB).
     */
    @Test
    void concurrentCopiesStayOffTheHeap() throws Exception {
        String source = Files.readString(Path.of(
                "src/main/java/com/company/emailservice/attachment/AttachmentStore.java"));
        assertThat(source).doesNotContain("readAllBytes");
        assertThat(source.split("new byte\\[", -1)).hasSize(2);
        assertThat(AttachmentStore.COPY_BUFFER).isEqualTo(8192);

        Path warmup = Files.createTempFile("es-att-warm-", ".bin");
        try (var out = Files.newOutputStream(warmup)) {
            AttachmentStore.copy(bytes(64 * 1024, (byte) 'a'), out, SIZE);
        }
        Files.deleteIfExists(warmup);

        String expected = shaOfA(SIZE);
        System.gc();
        long before = used();
        ExecutorService pool = Executors.newFixedThreadPool(4);
        List<Path> files = new ArrayList<>();
        try {
            List<Future<Path>> tasks = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                tasks.add(pool.submit(() -> copyOne(expected)));
            }
            for (Future<Path> task : tasks) {
                files.add(task.get());
            }
        } finally {
            pool.shutdownNow();
        }
        System.gc();
        long grew = used() - before;
        assertThat(grew).isLessThan(12_000_000L);
        for (Path file : files) {
            Files.deleteIfExists(file);
        }
    }

    /**
     * Scenario: the stream is longer than the cap.
     * Expected: the copy throws before it can write past the cap.
     */
    @Test
    void copyStopsAtTheCap() throws Exception {
        Path file = Files.createTempFile("es-att-cap-", ".bin");
        try (var out = Files.newOutputStream(file)) {
            assertThatThrownBy(() -> AttachmentStore.copy(bytes(100, (byte) 'b'), out, 32))
                    .isInstanceOf(AttachmentTooLargeException.class);
        }
        assertThat(Files.size(file)).isLessThanOrEqualTo(32L);
        Files.deleteIfExists(file);
    }

    /**
     * Scenario: SMTP reads the same attachment twice in one send.
     * Expected: both reads return the full file. A consumed S3 stream could not.
     */
    @Test
    void dataSourceRereadsTheFile() throws Exception {
        Path file = Files.createTempFile("es-att-reread-", ".bin");
        Files.writeString(file, "hello-again");
        FileBackedSource source = new FileBackedSource(file.toFile(), "note.txt", "text/plain");
        try (var first = source.getInputStream(); var second = source.getInputStream()) {
            assertThat(new String(first.readAllBytes())).isEqualTo("hello-again");
            assertThat(new String(second.readAllBytes())).isEqualTo("hello-again");
        }
        Files.deleteIfExists(file);
    }

    private static Path copyOne(String expected) throws Exception {
        Path file = Files.createTempFile("es-att-mem-", ".bin");
        try (var out = Files.newOutputStream(file)) {
            long copied = AttachmentStore.copy(bytes(SIZE, (byte) 'a'), out, 10_485_760L);
            if (copied != SIZE) {
                throw new AssertionError("copied " + copied);
            }
        }
        String actual;
        try (var in = Files.newInputStream(file)) {
            actual = sha(in);
        }
        if (!expected.equals(actual) || Files.size(file) != SIZE) {
            throw new AssertionError("file bytes diverged");
        }
        return file;
    }

    private static InputStream bytes(long size, byte value) {
        return new InputStream() {
            private long left = size;

            @Override
            public int read() {
                if (left == 0) {
                    return -1;
                }
                left--;
                return value & 0xff;
            }

            @Override
            public int read(byte[] buffer, int off, int len) {
                if (left == 0) {
                    return -1;
                }
                int n = (int) Math.min(len, left);
                Arrays.fill(buffer, off, off + n, value);
                left -= n;
                return n;
            }
        };
    }

    private static String shaOfA(long size) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] chunk = new byte[8192];
        Arrays.fill(chunk, (byte) 'a');
        long left = size;
        while (left > 0) {
            int n = (int) Math.min(chunk.length, left);
            digest.update(chunk, 0, n);
            left -= n;
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static String sha(InputStream in) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[8192];
        int n;
        while ((n = in.read(buffer)) >= 0) {
            digest.update(buffer, 0, n);
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static long used() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }
}
