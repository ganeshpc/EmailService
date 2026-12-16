package com.company.emailservice.attachment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.company.emailservice.config.AttachmentConfig;
import com.company.emailservice.config.AttachmentSettings;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.event.AttachmentRef;
import com.company.emailservice.failure.AttachmentRejectedException;
import com.company.emailservice.failure.AttachmentTooLargeException;
import com.company.emailservice.failure.ObjectStorageException;
import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Bucket, prefix and size rules, without Kafka. The delivery test covers SMTP.
 */
class AttachmentStoreTest {

    private Path dir;
    private S3Client s3;
    private AttachmentStore store;

    /** A fresh temp directory and a client that returns nothing until a test stubs it. */
    @BeforeEach
    void setUp() throws Exception {
        dir = Files.createTempDirectory("es-att-unit");
        s3 = mock(S3Client.class);
        EmailServiceProperties properties = new EmailServiceProperties();
        properties.limits.maxAttachmentBytes = 32;
        properties.limits.maxAttachmentsTotalBytes = 50;
        store = new AttachmentStore(s3, settings(dir), properties);
        store.prepareTempDir();
    }

    /**
     * Scenario: the test left files in its temp directory.
     * Expected: those files and the directory are deleted.
     */
    @AfterEach
    void removeDir() throws Exception {
        try (var walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception ignored) {
                    // The assertion above already ran. A leftover here is the OS, not the test.
                }
            });
        }
    }

    /**
     * Scenario: the MIME name has a path, a quote and a line break, or the type does.
     * Expected: the name is the last segment with those characters removed, and a
     * poisoned content type becomes the default. The type is not used for access.
     */
    @Test
    void namesAreSafeForAMimeHeader() {
        assertThat(AttachmentNames.fileName("../../\"weird\r\nname\".txt")).isEqualTo("weirdname.txt");
        assertThat(AttachmentNames.fileName("..")).isEqualTo("attachment");
        assertThat(AttachmentNames.fileName("report.pdf")).isEqualTo("report.pdf");
        assertThat(AttachmentNames.contentType(null)).isEqualTo(AttachmentNames.DEFAULT_TYPE);
        assertThat(AttachmentNames.contentType("text/plain\r\nBcc: x")).isEqualTo(AttachmentNames.DEFAULT_TYPE);
        assertThat(AttachmentNames.contentType("text/plain")).isEqualTo("text/plain");
        assertThat(AttachmentNames.contentType("image/png")).isEqualTo("image/png");
        assertThat(AttachmentNames.contentType("not a type")).isEqualTo(AttachmentNames.DEFAULT_TYPE);
        assertThat(AttachmentNames.contentType("application/pdf")).isEqualTo("application/pdf");
    }

    /**
     * Scenario: keys that look like they belong to the publisher but leave the prefix.
     * Expected: only a real prefix path is allowed. {@code ..} does not count.
     */
    @Test
    void prefixRejectsAnotherServicesKey() {
        assertThat(AttachmentStore.allowedKey("order-service/a.txt", "order-service")).isTrue();
        assertThat(AttachmentStore.allowedKey("order-service/nested/a.txt", "order-service")).isTrue();
        assertThat(AttachmentStore.allowedKey("billing-service/a.txt", "order-service")).isFalse();
        assertThat(AttachmentStore.allowedKey("order-service/../billing-service/a.txt", "order-service")).isFalse();
        assertThat(AttachmentStore.allowedKey("order-service/./a.txt", "order-service")).isFalse();
        assertThat(AttachmentStore.allowedKey("order-service/", "order-service")).isFalse();
    }

    /**
     * Scenario: dummy keys are set the way production must not set them.
     * Expected: keys without an endpoint fail startup. An endpoint without keys fails too.
     */
    @Test
    void keysAreOnlyValidWithAnEndpoint() {
        AttachmentSettings keysOnly = new AttachmentSettings();
        keysOnly.setAccessKey("test");
        keysOnly.setSecretKey("test");
        assertThatThrownBy(keysOnly::requireCoherent).hasMessageContaining("endpoint");
        AttachmentSettings endpointOnly = new AttachmentSettings();
        endpointOnly.setEndpoint("http://localhost:4566");
        assertThatThrownBy(endpointOnly::requireCoherent).hasMessageContaining("access-key");
        new AttachmentSettings().requireCoherent();
    }

    /**
     * Scenario: the bucket or the prefix is wrong.
     * Expected: permanent, and S3 is not called. The prefix is what stops one
     * publisher reading another service's object with the shared task role.
     */
    @Test
    void foreignBucketOrPrefixDoesNotTouchS3() {
        assertThatThrownBy(() -> store.fetch(List.of(ref("other", "order-service/a.txt", null)), "order-service"))
                .isInstanceOf(AttachmentRejectedException.class)
                .hasMessageContaining("not the attachments bucket");
        assertThatThrownBy(() -> store.fetch(List.of(ref("email-attachments", "billing-service/a.txt", null)), "order-service"))
                .isInstanceOf(AttachmentRejectedException.class)
                .hasMessageContaining("must start with");
        assertThatThrownBy(() -> store.fetch(
                        List.of(ref("email-attachments", "order-service/../billing-service/a.txt", null)), "order-service"))
                .isInstanceOf(AttachmentRejectedException.class);
        verify(s3, never()).headObject(any(HeadObjectRequest.class));
        assertThat(store.downloads()).isZero();
        assertThat(store.metadataReads()).isZero();
    }

    /**
     * Scenario: the real object is over the per-file cap, or two objects together
     * are over the per-email cap, or the declared size does not match.
     * Expected: permanent, and the body is not downloaded.
     */
    @Test
    void sizeChecksHappenBeforeTheDownload() {
        when(s3.headObject(any(HeadObjectRequest.class)))
                .thenReturn(head(40), head(30), head(30), head(8));

        assertThatThrownBy(() -> store.fetch(List.of(ref("email-attachments", "order-service/big.bin", null)), "order-service"))
                .isInstanceOf(AttachmentTooLargeException.class)
                .hasMessageContaining("per file");
        assertThatThrownBy(() -> store.fetch(List.of(
                        ref("email-attachments", "order-service/a.bin", null),
                        ref("email-attachments", "order-service/b.bin", null)), "order-service"))
                .isInstanceOf(AttachmentTooLargeException.class)
                .hasMessageContaining("per email");
        assertThatThrownBy(() -> store.fetch(List.of(ref("email-attachments", "order-service/c.bin", 4L)), "order-service"))
                .isInstanceOf(AttachmentRejectedException.class)
                .hasMessageContaining("does not match");

        verify(s3, never()).getObject(any(GetObjectRequest.class));
        assertThat(store.downloads()).isZero();
    }

    /**
     * Scenario: the object grows past the cap after the size check.
     * Expected: the temp file is removed and the failure is permanent.
     */
    @Test
    void aGrowingObjectCannotExceedTheCap() {
        when(s3.headObject(any(HeadObjectRequest.class))).thenReturn(head(8));
        when(s3.getObject(any(GetObjectRequest.class))).thenAnswer(invocation -> body(new byte[100]));

        assertThatThrownBy(() -> store.fetch(List.of(ref("email-attachments", "order-service/grow.bin", null)), "order-service"))
                .isInstanceOf(AttachmentTooLargeException.class)
                .hasMessageContaining("while streaming");
        assertThat(store.downloads()).isEqualTo(1);
        assertThat(leftovers()).isZero();
    }

    /**
     * Scenario: HeadObject says the key is missing, or access is denied.
     * Expected: temporary {@link ObjectStorageException}, and no body download.
     * A late upload can still succeed on a retry.
     */
    @Test
    void missingAndDeniedAreTemporary() {
        when(s3.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().statusCode(404).message("missing").build())
                .thenThrow(S3Exception.builder().statusCode(403).message("Access Denied").build());

        assertThatThrownBy(() -> store.fetch(List.of(ref("email-attachments", "order-service/gone.bin", null)), "order-service"))
                .isInstanceOf(ObjectStorageException.class)
                .hasCauseInstanceOf(NoSuchKeyException.class);
        assertThatThrownBy(() -> store.fetch(List.of(ref("email-attachments", "order-service/secret.bin", null)), "order-service"))
                .isInstanceOf(ObjectStorageException.class)
                .hasCauseInstanceOf(S3Exception.class);
        assertThat(store.downloads()).isZero();
    }

    /**
     * Scenario: nothing is listening on the S3 port.
     * Expected: the failure is an {@link ObjectStorageException}, which the
     * classifier treats as temporary and which does not open the SMTP breaker.
     */
    @Test
    void unreachableStorageIsTemporary() {
        AttachmentSettings settings = settings(dir);
        settings.setEndpoint("http://127.0.0.1:9");
        settings.setPathStyle(true);
        settings.setAccessKey("test");
        settings.setSecretKey("test");
        settings.setCallTimeout(Duration.ofSeconds(2));
        try (S3Client client = new AttachmentConfig().attachmentsS3Client(settings)) {
            AttachmentStore live = new AttachmentStore(client, settings, new EmailServiceProperties());
            assertThatThrownBy(() -> live.fetch(
                            List.of(ref("email-attachments", "order-service/a.txt", null)), "order-service"))
                    .isInstanceOf(ObjectStorageException.class);
        }
    }

    /**
     * Scenario: a crash left an {@code es-att-} file, then a real download is deleted.
     * Expected: startup removes only those leftovers, and {@link AttachmentStore#delete}
     * removes the file a send just used.
     */
    @Test
    void leftoversAndFinishedFilesAreRemoved() throws Exception {
        Path leftover = Files.createTempFile(dir, "es-att-", ".bin");
        Path keep = dir.resolve("keep.txt");
        Files.writeString(keep, "keep");
        store.prepareTempDir();
        assertThat(leftover).doesNotExist();
        assertThat(keep).exists();

        when(s3.headObject(any(HeadObjectRequest.class))).thenReturn(head(5));
        when(s3.getObject(any(GetObjectRequest.class))).thenAnswer(invocation -> body("hello".getBytes()));
        List<StoredAttachment> files = store.fetch(
                List.of(ref("email-attachments", "order-service/note.txt", null)), "order-service");
        assertThat(files.get(0).file()).exists();
        assertThat(files.get(0).fileName()).isEqualTo("note.txt");
        store.delete(files);
        assertThat(files.get(0).file()).doesNotExist();
    }

    /** Attachment settings that use this temp directory and the test bucket. */
    private static AttachmentSettings settings(Path dir) {
        AttachmentSettings settings = new AttachmentSettings();
        settings.setTempDir(dir.toString());
        settings.setBucket("email-attachments");
        return settings;
    }

    /** An attachment reference with a fixed name and type. */
    private static AttachmentRef ref(String bucket, String key, Long size) {
        return new AttachmentRef(bucket, key, "note.txt", "text/plain", size);
    }

    /** A head response whose content length is this size. */
    private static HeadObjectResponse head(long size) {
        return HeadObjectResponse.builder().contentLength(size).build();
    }

    /** An object body stream of these bytes. */
    private static ResponseInputStream<GetObjectResponse> body(byte[] bytes) {
        return new ResponseInputStream<>(
                GetObjectResponse.builder().build(), AbortableInputStream.create(new ByteArrayInputStream(bytes)));
    }

    /** How many {@code es-att-} files remain in the temp directory. */
    private int leftovers() {
        try (var files = Files.newDirectoryStream(dir, "es-att-*")) {
            int count = 0;
            for (Path ignored : files) {
                count++;
            }
            return count;
        } catch (Exception ex) {
            return -1;
        }
    }
}
