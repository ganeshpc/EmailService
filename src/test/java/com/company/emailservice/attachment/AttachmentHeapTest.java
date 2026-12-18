package com.company.emailservice.attachment;

import static org.assertj.core.api.Assertions.assertThat;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.event.EmailContent;
import com.company.emailservice.send.SmtpEmailSender;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.simplejavamail.api.mailer.Mailer;
import org.simplejavamail.api.mailer.config.TransportStrategy;
import org.simplejavamail.mailer.MailerBuilder;

/**
 * Several near-10 MB sends at once must not keep those files on the heap.
 *
 * <p>The sink discards the SMTP DATA bytes, so the peak is the sender, not a
 * mailbox. Heap used is sampled on a side thread. The bound is below two
 * attachment sizes: three buffered copies would be about 30 MB.
 */
class AttachmentHeapTest {

    /** Just under 10 MB. Three of these in flight are the case the design calls out. */
    private static final int SIZE = 10 * 1024 * 1024 - 4096;

    /**
     * Under two attachment sizes. Three retained copies would be about 30 MB.
     * Three runs with this size grew the heap by exactly 12 MiB (baseline about
     * 13.5 MB, peak about 26.2 MB) while all three DATA commands overlapped and
     * about 43 MB was received. The same send with 256 KB files grew by exactly
     * 10 MiB, so the larger files added about 2 MB, not another copy per email.
     */
    private static final long HEAP_BOUND = 16L * 1024 * 1024;

    /**
     * Scenario: three near-10 MB attachments are sent together to an SMTP sink that discards DATA.
     * Expected: more than one DATA command overlaps, more bytes arrive than the three files,
     * and heap growth stays under 16 MB.
     */
    @Test
    void concurrentLargeSendsStayOffTheHeap() throws Exception {
        DiscardSmtp smtp = DiscardSmtp.start();
        TransportStrategy.SMTP.setOpportunisticTLS(false);
        Mailer mailer = MailerBuilder.withSMTPServer("127.0.0.1", smtp.port())
                .withTransportStrategy(TransportStrategy.SMTP)
                .withConnectionPoolCoreSize(0)
                .withConnectionPoolMaxSize(3)
                .withConnectionPoolClaimTimeoutMillis(20_000)
                .withProperty("mail.smtp.connectiontimeout", "5000")
                .withProperty("mail.smtp.timeout", "120000")
                .withProperty("mail.smtp.writetimeout", "120000")
                .withProperty("mail.smtp.starttls.enable", "false")
                .withProperty("mail.smtp.starttls.required", "false")
                .buildMailer();
        SmtpEmailSender sender = new SmtpEmailSender(mailer, new EmailServiceProperties());
        Path dir = Files.createTempDirectory("es-att-heap");
        Path[] files = new Path[3];
        for (int i = 0; i < files.length; i++) {
            files[i] = dir.resolve("file-" + i + ".bin");
            writeSize(files[i], SIZE);
        }
        MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
        System.gc();
        Thread.sleep(50);
        System.gc();
        long baseline = memory.getHeapMemoryUsage().getUsed();
        AtomicLong peak = new AtomicLong(baseline);
        AtomicInteger sampling = new AtomicInteger(1);
        Thread sampler = new Thread(() -> {
            while (sampling.get() == 1) {
                peak.accumulateAndGet(memory.getHeapMemoryUsage().getUsed(), Math::max);
                try {
                    Thread.sleep(5);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "heap-sample");
        sampler.setDaemon(true);
        sampler.start();
        ExecutorService pool = Executors.newFixedThreadPool(3);
        CountDownLatch start = new CountDownLatch(1);
        try {
            for (int i = 0; i < 3; i++) {
                int id = i;
                pool.submit(() -> {
                    start.await();
                    sender.send(content("heap-" + id), "<p>x</p>", List.of(
                            new StoredAttachment(files[id].toFile(), "file-" + id + ".bin", "application/octet-stream")),
                            "<00000000-0000-4000-8000-000000000003@companyname.com>");
                    return null;
                });
            }
            start.countDown();
            pool.shutdown();
            assertThat(pool.awaitTermination(120, TimeUnit.SECONDS)).isTrue();
        } finally {
            sampling.set(0);
            sampler.join(1000);
            pool.shutdownNow();
            mailer.shutdownConnectionPool();
            smtp.close();
            for (Path file : files) {
                Files.deleteIfExists(file);
            }
            Files.deleteIfExists(dir);
        }
        long delta = peak.get() - baseline;
        assertThat(smtp.maxInData()).isGreaterThan(1);
        assertThat(smtp.received()).isGreaterThan(3L * SIZE);
        assertThat(delta)
                .as("baseline=%d peak=%d delta=%d size=%d concurrency=3", baseline, peak.get(), delta, SIZE)
                .isLessThan(HEAP_BOUND);
    }

    /** Minimal full-content event for one heap send. */
    private static EmailContent content(String id) {
        return new EmailContent(
                id, "order-service", null, null,
                List.of("ganesh@example.com"), List.of(), List.of(),
                "Big", "<p>x</p>", null, "normal", List.of(), null, null, null);
    }

    /** Writes this many bytes without holding the whole file in one array. */
    private static void writeSize(Path path, int size) throws IOException {
        byte[] buffer = new byte[8192];
        for (int i = 0; i < buffer.length; i++) {
            buffer[i] = (byte) (i & 0xff);
        }
        try (OutputStream out = Files.newOutputStream(path)) {
            int left = size;
            while (left > 0) {
                int n = Math.min(buffer.length, left);
                out.write(buffer, 0, n);
                left -= n;
            }
        }
    }

    /**
     * Accepts SMTP and drops the DATA bytes. Nothing from the message is kept.
     */
    private static final class DiscardSmtp implements AutoCloseable {

        private final ServerSocket server;
        private final ExecutorService threads = Executors.newCachedThreadPool(task -> {
            Thread thread = new Thread(task, "discard-smtp");
            thread.setDaemon(true);
            return thread;
        });
        private final AtomicLong received = new AtomicLong();
        private final AtomicInteger inData = new AtomicInteger();
        private final AtomicInteger maxInData = new AtomicInteger();
        private volatile boolean closed;

        /** Holds the already-bound server socket. */
        private DiscardSmtp(ServerSocket server) {
            this.server = server;
        }

        /** Listens on a free loopback port and accepts connections in the background. */
        static DiscardSmtp start() throws IOException {
            ServerSocket socket = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));
            DiscardSmtp smtp = new DiscardSmtp(socket);
            Thread accept = new Thread(smtp::acceptLoop, "discard-smtp-accept");
            accept.setDaemon(true);
            accept.start();
            return smtp;
        }

        /** Port the discard server bound. */
        int port() {
            return server.getLocalPort();
        }

        /** Bytes read while DATA was being discarded. */
        long received() {
            return received.get();
        }

        /** Most DATA commands that were in progress at once. */
        int maxInData() {
            return maxInData.get();
        }

        /** Stops accept threads and closes the server socket. */
        @Override
        public void close() {
            closed = true;
            threads.shutdownNow();
            try {
                server.close();
            } catch (IOException ex) {
                // The test is finished.
            }
        }

        /** Accepts clients until the server is closed. */
        private void acceptLoop() {
            while (!closed) {
                try {
                    Socket socket = server.accept();
                    threads.execute(() -> handle(socket));
                } catch (IOException ex) {
                    if (!closed) {
                        throw new IllegalStateException("discard smtp accept failed", ex);
                    }
                }
            }
        }

        /** Speaks enough SMTP to accept a message and discard its DATA. */
        private void handle(Socket socket) {
            try (socket) {
                socket.setSoTimeout(120_000);
                InputStream in = socket.getInputStream();
                OutputStream out = socket.getOutputStream();
                reply(out, "220 localhost discard");
                String line;
                while ((line = readLine(in)) != null) {
                    String command = line.toUpperCase(java.util.Locale.ROOT);
                    if (command.startsWith("EHLO") || command.startsWith("HELO") || command.startsWith("MAIL")
                            || command.startsWith("RCPT") || command.startsWith("RSET") || command.startsWith("NOOP")) {
                        reply(out, "250 ok");
                    } else if ("DATA".equals(command)) {
                        reply(out, "354 send");
                        int now = inData.incrementAndGet();
                        maxInData.accumulateAndGet(now, Math::max);
                        try {
                            discardUntilDot(in);
                        } finally {
                            inData.decrementAndGet();
                        }
                        reply(out, "250 2.0.0 ok");
                    } else if (command.startsWith("QUIT")) {
                        reply(out, "221 bye");
                        return;
                    } else {
                        reply(out, "250 ok");
                    }
                }
            } catch (IOException ex) {
                // The client closed, or the test stopped the server.
            }
        }

        /** Counts DATA bytes until the end-of-data marker. */
        private void discardUntilDot(InputStream in) throws IOException {
            byte[] buffer = new byte[8192];
            byte[] end = {'\r', '\n', '.', '\r', '\n'};
            int match = 0;
            int read;
            while ((read = in.read(buffer)) >= 0) {
                received.addAndGet(read);
                for (int i = 0; i < read; i++) {
                    if (buffer[i] == end[match]) {
                        match++;
                        if (match == end.length) {
                            return;
                        }
                    } else {
                        match = buffer[i] == '\r' ? 1 : 0;
                    }
                }
            }
        }

        /** Reads one command line, keeping at most 512 characters. */
        private static String readLine(InputStream in) throws IOException {
            StringBuilder line = new StringBuilder();
            int b;
            while ((b = in.read()) >= 0 && b != '\n') {
                if (b != '\r' && line.length() < 512) {
                    line.append((char) b);
                }
            }
            if (b < 0 && line.isEmpty()) {
                return null;
            }
            return line.toString();
        }

        /** Writes one SMTP reply and flushes it. */
        private static void reply(OutputStream out, String line) throws IOException {
            out.write(line.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            out.write('\r');
            out.write('\n');
            out.flush();
        }
    }
}
