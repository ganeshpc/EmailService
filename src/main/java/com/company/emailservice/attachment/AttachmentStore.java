package com.company.emailservice.attachment;

import com.company.emailservice.config.AttachmentSettings;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.event.AttachmentRef;
import com.company.emailservice.failure.AttachmentRejectedException;
import com.company.emailservice.failure.AttachmentTooLargeException;
import com.company.emailservice.failure.ObjectStorageException;
import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

/**
 * Downloads attachment objects after the dedupe claim and before SMTP.
 *
 * <p>The event carries a reference, never the bytes (the claim check pattern:
 * Kafka stays small, S3 holds the file). This class checks the bucket and the
 * key prefix with no network call, then reads each object's size with
 * {@code HeadObject}, and only then streams the body. A file over the cap, a
 * total over the cap, a size that does not match {@code sizeBytes}, a foreign
 * bucket or a foreign prefix stops the attempt before any body is read.
 *
 * <p>The body is copied with one {@link #COPY_BUFFER} array into a temp file.
 * The file is what SMTP reads, including a second read in the same send. The
 * bytes are not kept as a {@code byte[]} of the file size. Several 10 MB sends
 * at once cost one small buffer each, plus the temp files on disk, not a heap
 * copy per file. The mail library may still buffer the one message it is
 * writing; the bulkhead caps how many of those overlap.
 *
 * <p>Why the prefix rule exists: there is one bucket and one IAM role that can
 * read every prefix. The key prefix is the only thing that ties an object to
 * the publisher. Without it, {@code order-service} could attach
 * {@code billing-service/payroll.csv} and mail it out. A {@code ..} segment is
 * rejected too, because {@code order-service/../billing-service/file} starts
 * with the right text and still names another service's object.
 *
 * <p>S3 errors, including a missing object and access denied, are
 * {@link ObjectStorageException} (temporary). The publisher may upload after
 * the event. See that class for the decision.
 *
 * <p>See docs/concepts.md, "The claim check pattern".
 */
@Component
public class AttachmentStore {

    private static final Logger log = LoggerFactory.getLogger(AttachmentStore.class);

    /** The only array the copy allocates. Tests assert this stays 8192. */
    public static final int COPY_BUFFER = 8192;

    /** Temp files start with this so startup cleanup does not touch anything else. */
    static final String TEMP_PREFIX = "es-att-";

    private final S3Client s3;
    private final AttachmentSettings settings;
    private final EmailServiceProperties properties;
    private final Path tempDir;
    private final LongAdder metadataReads = new LongAdder();
    private final LongAdder downloads = new LongAdder();

    /**
     * @param s3 the shared client from {@link com.company.emailservice.config.AttachmentConfig}
     * @param settings bucket and temp directory
     * @param properties the per-file and per-email caps
     */
    public AttachmentStore(S3Client s3, AttachmentSettings settings, EmailServiceProperties properties) {
        this.s3 = s3;
        this.settings = settings;
        this.properties = properties;
        this.tempDir = Path.of(settings.getTempDir());
    }

    /**
     * Creates the temp directory and deletes {@code es-att-*} files left by a
     * crash. A file still being sent in this process does not exist yet.
     */
    @PostConstruct
    public void prepareTempDir() {
        try {
            Files.createDirectories(tempDir);
            int removed = 0;
            try (DirectoryStream<Path> files = Files.newDirectoryStream(tempDir, TEMP_PREFIX + "*")) {
                for (Path file : files) {
                    Files.deleteIfExists(file);
                    removed++;
                }
            }
            if (removed > 0) {
                log.info("removed {} leftover attachment files from {}", removed, tempDir);
            }
        } catch (IOException ex) {
            throw new IllegalStateException("could not prepare " + tempDir, ex);
        }
    }

    /**
     * Checks every reference, then streams each object. On any failure, files
     * already written for this call are deleted before the exception leaves.
     *
     * @param refs references from the event; empty skips S3
     * @param sourceService the publisher; the key must start with {@code sourceService/}
     * @return temp files in event order; empty when there are no attachments
     */
    public List<StoredAttachment> fetch(List<AttachmentRef> refs, String sourceService) {
        if (refs == null || refs.isEmpty()) {
            return List.of();
        }
        for (AttachmentRef ref : refs) {
            rejectForeign(ref, sourceService);
        }
        long maxFile = properties.limits.maxAttachmentBytes;
        long maxTotal = properties.limits.maxAttachmentsTotalBytes;
        List<Long> sizes = new ArrayList<>(refs.size());
        long declared = 0L;
        for (AttachmentRef ref : refs) {
            long size = headSize(ref);
            if (size > maxFile) {
                throw new AttachmentTooLargeException(
                        "attachment " + ref.key() + " is " + size + " bytes, the maximum per file is " + maxFile);
            }
            if (ref.sizeBytes() != null && ref.sizeBytes() != size) {
                throw new AttachmentRejectedException(
                        "declared sizeBytes " + ref.sizeBytes() + " does not match object size " + size
                                + " for " + ref.key());
            }
            declared += size;
            if (declared > maxTotal) {
                throw new AttachmentTooLargeException(
                        "attachments total " + declared + " bytes, the maximum per email is " + maxTotal);
            }
            sizes.add(size);
        }
        List<StoredAttachment> stored = new ArrayList<>();
        try {
            long running = 0L;
            for (int i = 0; i < refs.size(); i++) {
                StoredAttachment file = download(refs.get(i), sizes.get(i), running, maxFile, maxTotal);
                running += file.file().length();
                stored.add(file);
            }
            return List.copyOf(stored);
        } catch (RuntimeException ex) {
            delete(stored);
            throw ex;
        }
    }

    /**
     * Deletes temp files after the send, whether it worked, failed, or threw.
     * A delete error is logged and swallowed so a successful send is still recorded.
     *
     * @param files files returned by {@link #fetch}; null is ignored
     */
    public void delete(List<StoredAttachment> files) {
        if (files == null) {
            return;
        }
        for (StoredAttachment file : files) {
            if (file == null || file.file() == null) {
                continue;
            }
            try {
                Files.deleteIfExists(file.file().toPath());
            } catch (IOException ex) {
                log.warn("could not delete temp attachment {}", file.file().getAbsolutePath());
            }
        }
    }

    /** @return how many {@code HeadObject} calls this process has started */
    public long metadataReads() { return metadataReads.sum(); }

    /** @return how many {@code GetObject} calls this process has started */
    public long downloads() { return downloads.sum(); }

    /** Zeros the counters. Tests use this so a scenario starts at zero. */
    public void resetCounters() {
        metadataReads.reset();
        downloads.reset();
    }

    /**
     * Copies {@code in} to {@code out} and stops before writing a byte past
     * {@code maxBytes}. The only array is {@link #COPY_BUFFER}. An object that
     * grew after the size check cannot land a larger file on disk.
     *
     * @param in the S3 body, or any stream in a test
     * @param out the temp file
     * @param maxBytes the cap for this copy; the per-file cap or the remaining email cap
     * @return bytes written, which is at most {@code maxBytes}
     */
    public static long copy(InputStream in, OutputStream out, long maxBytes) throws IOException {
        byte[] buffer = new byte[COPY_BUFFER];
        long total = 0L;
        int read;
        while ((read = in.read(buffer)) >= 0) {
            if (read == 0) {
                continue;
            }
            if (read > maxBytes - total) {
                throw new AttachmentTooLargeException("streamed attachment exceeded " + maxBytes + " bytes");
            }
            out.write(buffer, 0, read);
            total += read;
        }
        return total;
    }

    /**
     * True when the key is {@code sourceService/} plus a relative path that
     * never leaves that prefix. Empty, {@code .} and {@code ..} segments fail.
     */
    static boolean allowedKey(String key, String sourceService) {
        if (key == null || sourceService == null || sourceService.isBlank()) {
            return false;
        }
        String prefix = sourceService + "/";
        if (!key.startsWith(prefix) || key.length() == prefix.length()) {
            return false;
        }
        for (String segment : key.split("/", -1)) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                return false;
            }
        }
        return true;
    }

    /** Rejects another bucket or a key outside the publisher prefix before any S3 call. */
    private void rejectForeign(AttachmentRef ref, String sourceService) {
        if (!settings.getBucket().equals(ref.bucket())) {
            throw new AttachmentRejectedException(
                    "bucket " + ref.bucket() + " is not the attachments bucket " + settings.getBucket());
        }
        if (!allowedKey(ref.key(), sourceService)) {
            throw new AttachmentRejectedException(
                    "key " + ref.key() + " must start with " + sourceService
                            + "/ so a publisher cannot read another service's files");
        }
    }

    /** Reads the object size so the caps are applied before any body bytes are downloaded. */
    private long headSize(AttachmentRef ref) {
        metadataReads.increment();
        try {
            HeadObjectResponse head = s3.headObject(HeadObjectRequest.builder()
                    .bucket(ref.bucket())
                    .key(ref.key())
                    .build());
            Long length = head.contentLength();
            if (length == null || length < 0) {
                throw new ObjectStorageException("object " + ref.key() + " has no content length", null);
            }
            return length;
        } catch (AttachmentTooLargeException | AttachmentRejectedException | ObjectStorageException ex) {
            throw ex;
        } catch (RuntimeException ex) {
            throw storage(ref, ex);
        }
    }

    /** Streams one object into a temp file under the remaining cap and deletes that file if the copy fails. */
    private StoredAttachment download(AttachmentRef ref, long expected, long running, long maxFile, long maxTotal) {
        long room = Math.min(maxFile, maxTotal - running);
        downloads.increment();
        Path path;
        try {
            Files.createDirectories(tempDir);
            path = Files.createTempFile(tempDir, TEMP_PREFIX, ".bin");
        } catch (IOException ex) {
            throw new ObjectStorageException("could not create a temp file for " + ref.key(), ex);
        }
        try (var in = s3.getObject(GetObjectRequest.builder().bucket(ref.bucket()).key(ref.key()).build());
                OutputStream out = Files.newOutputStream(path)) {
            long copied;
            try {
                copied = copy(in, out, room);
            } catch (AttachmentTooLargeException ex) {
                throw new AttachmentTooLargeException(room == maxFile
                        ? "attachment " + ref.key() + " exceeded " + maxFile + " bytes while streaming"
                        : "attachments exceeded " + maxTotal + " bytes per email while streaming");
            }
            if (copied != expected) {
                throw new AttachmentRejectedException(
                        "object " + ref.key() + " changed from " + expected + " bytes to " + copied
                                + " while streaming");
            }
        } catch (AttachmentTooLargeException | AttachmentRejectedException ex) {
            deletePath(path);
            throw ex;
        } catch (Exception ex) {
            deletePath(path);
            throw storage(ref, ex);
        }
        return new StoredAttachment(
                path.toFile(),
                AttachmentNames.fileName(ref.fileName()),
                AttachmentNames.contentType(ref.contentType()));
    }

    /** Removes a partial temp file; a delete failure is logged and does not replace the original error. */
    private static void deletePath(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ex) {
            log.warn("could not delete partial attachment {}", path);
        }
    }

    /**
     * Wraps an SDK or IO failure. {@code NoSuchKey} and {@code AccessDenied} take
     * this path on purpose: both are temporary. See {@link ObjectStorageException}.
     */
    private static ObjectStorageException storage(AttachmentRef ref, Exception ex) {
        if (ex instanceof ObjectStorageException already) {
            return already;
        }
        return new ObjectStorageException(
                "s3 " + ref.bucket() + "/" + ref.key() + ": " + ex.getClass().getSimpleName(), ex);
    }
}
