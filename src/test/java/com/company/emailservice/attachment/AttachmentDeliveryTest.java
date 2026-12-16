package com.company.emailservice.attachment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.company.emailservice.KafkaRecords;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.send.ProtectedSend;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.ServerSetup;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import jakarta.mail.internet.MimeMessage;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * Attachments against Kafka, Postgres, LocalStack and GreenMail.
 *
 * <p>Caps are 32 bytes per file and 50 per email so the tests do not upload
 * 10 MB objects. The copy loop's memory behaviour is {@code AttachmentStreamTest}.
 */
@SpringBootTest
class AttachmentDeliveryTest {

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2")).withStartupTimeout(Duration.ofMinutes(3));
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine")).withStartupTimeout(Duration.ofMinutes(3));
    private static final LocalStackContainer LOCAL_STACK = new LocalStackContainer(
            DockerImageName.parse("localstack/localstack:4.14.0").asCompatibleSubstituteFor("localstack/localstack"))
            .withServices(LocalStackContainer.Service.S3)
            .withStartupTimeout(Duration.ofMinutes(3));
    private static final GreenMail GREEN_MAIL = new GreenMail(new ServerSetup(0, "127.0.0.1", ServerSetup.PROTOCOL_SMTP));
    private static final Path TEMP = Path.of(System.getProperty("java.io.tmpdir"), "email-service-attachments-it");
    private static S3Client admin;
    private static int published;

    static {
        KAFKA.start();
        POSTGRES.start();
        LOCAL_STACK.start();
        GREEN_MAIL.start();
        admin = S3Client.builder()
                .endpointOverride(LOCAL_STACK.getEndpointOverride(LocalStackContainer.Service.S3))
                .region(Region.of(LOCAL_STACK.getRegion()))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        LOCAL_STACK.getAccessKey(), LOCAL_STACK.getSecretKey())))
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(true)
                        .chunkedEncodingEnabled(false)
                        .build())
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .build();
        admin.createBucket(builder -> builder.bucket(AttachmentMail.BUCKET));
    }

    /** Points the app at the containers. Retry delays stay long so a missing object is not republished mid-test. */
    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("email-service.smtp.host", () -> "127.0.0.1");
        registry.add("email-service.smtp.port", () -> Integer.toString(GREEN_MAIL.getSmtp().getPort()));
        registry.add("email-service.smtp.transport", () -> "SMTP");
        registry.add("email-service.attachments.endpoint", () -> LOCAL_STACK.getEndpointOverride(LocalStackContainer.Service.S3).toString());
        registry.add("email-service.attachments.access-key", LOCAL_STACK::getAccessKey);
        registry.add("email-service.attachments.secret-key", LOCAL_STACK::getSecretKey);
        registry.add("email-service.attachments.region", LOCAL_STACK::getRegion);
        registry.add("email-service.attachments.path-style", () -> "true");
        registry.add("email-service.attachments.bucket", () -> AttachmentMail.BUCKET);
        registry.add("email-service.attachments.temp-dir", TEMP::toString);
        registry.add("email-service.limits.max-attachment-bytes", () -> "32");
        registry.add("email-service.limits.max-attachments-total-bytes", () -> "50");
        registry.add("email-service.retry.delay-30s", () -> "1h");
        registry.add("email-service.retry.delay-5m", () -> "1h");
        registry.add("email-service.retry.delay-1h", () -> "1h");
        registry.add("email-service.retry.jitter-ratio", () -> "0");
        registry.add("email-service.protection.minimum-number-of-calls", () -> "3");
        registry.add("email-service.protection.sliding-window-size", () -> "10");
    }

    @Autowired private KafkaTemplate<String, String> kafka;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private EmailServiceProperties properties;
    @Autowired private AttachmentStore store;
    @Autowired private ProtectedSend protectedSend;
    @Autowired private ObjectMapper mapper;

    /** Each scenario starts from an empty inbox, a closed breaker and zero S3 counters. */
    @BeforeEach
    void reset() throws Exception {
        GREEN_MAIL.purgeEmailFromAllMailboxes();
        store.resetCounters();
        protectedSend.circuitBreaker().reset();
    }

    @AfterAll
    static void stop() {
        GREEN_MAIL.stop();
        admin.close();
    }

    /**
     * Scenario: one event names two objects under the publisher's prefix.
     * Expected: one email, both names, both checksums, the row SENT, and no temp file left.
     */
    @Test
    void twoAttachmentsArriveIntact() throws Exception {
        byte[] one = "alpha-one\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] two = "beta-two-two".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        put("order-service/one.txt", one);
        put("order-service/two.txt", two);
        publish("two-files", AttachmentMail.event("two-files",
                AttachmentMail.ref(AttachmentMail.BUCKET, "order-service/one.txt", "one.txt", null) + ","
                        + AttachmentMail.ref(AttachmentMail.BUCKET, "order-service/two.txt", "two.txt", null)));
        awaitCommitted();

        assertThat(statusOf("two-files")).isEqualTo("SENT");
        assertThat(GREEN_MAIL.getReceivedMessages()).hasSize(1);
        Map<String, String> hashes = AttachmentMail.hashes(GREEN_MAIL.getReceivedMessages()[0]);
        assertThat(hashes).containsEntry("one.txt", AttachmentMail.sha(one)).containsEntry("two.txt", AttachmentMail.sha(two));
        assertThat(store.downloads()).isEqualTo(2);
        assertThat(tempLeftovers()).isZero();
    }

    /**
     * Scenario: the file name contains a path, quotes and a line break.
     * Expected: the delivered part name is the sanitized text, with none of those characters.
     */
    @Test
    void dangerousFileNameIsSanitized() throws Exception {
        put("order-service/weird.txt", "ok".getBytes());
        var root = mapper.createObjectNode();
        root.put("eventId", "dirty-name");
        root.put("sourceService", "order-service");
        root.put("schemaVersion", 1);
        root.putArray("to").add("ganesh@example.com");
        root.put("subject", "Name");
        root.put("bodyHtml", "<p>Hi</p>");
        var attachment = root.putArray("attachments").addObject();
        attachment.put("bucket", AttachmentMail.BUCKET);
        attachment.put("key", "order-service/weird.txt");
        attachment.put("fileName", "../../\"weird\r\nname\".txt");
        publish("dirty-name", mapper.writeValueAsString(root));
        awaitCommitted();

        assertThat(statusOf("dirty-name")).isEqualTo("SENT");
        MimeMessage message = GREEN_MAIL.getReceivedMessages()[0];
        assertThat(AttachmentMail.hashes(message)).containsKey("weirdname.txt");
        String disposition = AttachmentMail.dispositions(message);
        assertThat(disposition).contains("weirdname.txt");
        assertThat(disposition).doesNotContain("../").doesNotContain("\r").doesNotContain("\n");
    }

    /**
     * Scenario: the same event is published again after the object is deleted.
     * Expected: still one email, still SENT, and no second HeadObject or GetObject.
     */
    @Test
    void duplicateDownloadsNothing() throws Exception {
        put("order-service/once.txt", "once".getBytes());
        String json = AttachmentMail.event("dup-file",
                AttachmentMail.ref(AttachmentMail.BUCKET, "order-service/once.txt", "once.txt", null));
        publish("dup-file", json);
        awaitCommitted();
        long reads = store.metadataReads();
        long gets = store.downloads();
        admin.deleteObject(DeleteObjectRequest.builder().bucket(AttachmentMail.BUCKET).key("order-service/once.txt").build());
        publish("dup-file", json);
        awaitCommitted();

        assertThat(statusOf("dup-file")).isEqualTo("SENT");
        assertThat(GREEN_MAIL.getReceivedMessages()).hasSize(1);
        assertThat(store.metadataReads()).isEqualTo(reads);
        assertThat(store.downloads()).isEqualTo(gets);
    }

    /** Scenario: real object over the per-file cap. Expected: FAILED, dead letter, no body download, no mail. */
    @Test
    void perFileCapIsPermanent() throws Exception {
        put("order-service/big.bin", new byte[40]);
        expectPermanent("cap-file", AttachmentMail.event("cap-file",
                AttachmentMail.ref(AttachmentMail.BUCKET, "order-service/big.bin", "big.bin", null)), "per file", true);
    }

    /** Scenario: two objects are each legal and together over the per-email cap. Expected: FAILED, no download. */
    @Test
    void perEmailCapIsPermanent() throws Exception {
        put("order-service/a.bin", new byte[30]);
        put("order-service/b.bin", new byte[30]);
        expectPermanent("cap-mail", AttachmentMail.event("cap-mail",
                AttachmentMail.ref(AttachmentMail.BUCKET, "order-service/a.bin", "a.bin", null) + ","
                        + AttachmentMail.ref(AttachmentMail.BUCKET, "order-service/b.bin", "b.bin", null)),
                "per email", true);
    }

    /** Scenario: declared sizeBytes is not the object's size. Expected: permanent, no download. */
    @Test
    void declaredSizeMustMatch() throws Exception {
        put("order-service/sized.txt", "abcdefgh".getBytes());
        expectPermanent("bad-size", AttachmentMail.event("bad-size",
                AttachmentMail.ref(AttachmentMail.BUCKET, "order-service/sized.txt", "sized.txt", 4)),
                "does not match", true);
    }

    /** Scenario: the event names a different bucket. Expected: permanent, and S3 is not called. */
    @Test
    void wrongBucketIsPermanent() throws Exception {
        expectPermanent("bad-bucket", AttachmentMail.event("bad-bucket",
                AttachmentMail.ref("other-bucket", "order-service/a.txt", "a.txt", null)),
                "not the attachments bucket", false);
    }

    /**
     * Scenario: the key is another service's prefix, and that object exists.
     * Expected: permanent, and the object is not downloaded. The shared role can read it;
     * the prefix is what stops the send.
     */
    @Test
    void foreignPrefixIsPermanent() throws Exception {
        put("billing-service/invoice.txt", "secret".getBytes());
        expectPermanent("bad-prefix", AttachmentMail.event("bad-prefix",
                AttachmentMail.ref(AttachmentMail.BUCKET, "billing-service/invoice.txt", "invoice.txt", null)),
                "must start with", false);
    }

    /**
     * Scenario: the object is not in the bucket yet. Three such events, so a storage
     * failure counted by the SMTP breaker would open it (minimum 3 calls).
     * Expected: each row stays PENDING, each event is on the retry topic, the breaker stays closed.
     */
    @Test
    void missingObjectIsRetriedAndDoesNotOpenTheBreaker() throws Exception {
        CircuitBreaker breaker = protectedSend.circuitBreaker();
        for (int i = 1; i <= 3; i++) {
            String id = "missing-" + i;
            publish(id, AttachmentMail.event(id,
                    AttachmentMail.ref(AttachmentMail.BUCKET, "order-service/" + id + ".txt", "note.txt", null)));
            awaitCommitted();
            assertThat(statusOf(id)).isEqualTo("PENDING");
            assertThat(KafkaRecords.containsKey(
                    KAFKA.getBootstrapServers(), properties.topics.retry30s, id, Duration.ofSeconds(15))).isTrue();
        }
        assertThat(GREEN_MAIL.getReceivedMessages()).isEmpty();
        assertThat(store.downloads()).isZero();
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(breaker.getMetrics().getNumberOfFailedCalls()).isZero();
    }

    private void expectPermanent(String id, String json, String reason, boolean readsMetadata) throws Exception {
        long reads = store.metadataReads();
        long gets = store.downloads();
        publish(id, json);
        awaitCommitted();
        assertThat(statusOf(id)).isEqualTo("FAILED");
        assertThat(reasonOf(id)).contains(reason);
        assertThat(GREEN_MAIL.getReceivedMessages()).isEmpty();
        assertThat(store.downloads()).isEqualTo(gets);
        if (readsMetadata) {
            assertThat(store.metadataReads()).isGreaterThan(reads);
        } else {
            assertThat(store.metadataReads()).isEqualTo(reads);
        }
        assertThat(KafkaRecords.containsKey(
                KAFKA.getBootstrapServers(), properties.topics.dlt, id, Duration.ofSeconds(15))).isTrue();
        assertThat(tempLeftovers()).isZero();
    }

    private static void put(String key, byte[] body) {
        admin.putObject(PutObjectRequest.builder().bucket(AttachmentMail.BUCKET).key(key).build(), RequestBody.fromBytes(body));
    }

    private void publish(String eventId, String json) throws Exception {
        published++;
        kafka.send(properties.topics.normal, eventId, json).get(15, TimeUnit.SECONDS);
    }

    private void awaitCommitted() {
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200))
                .until(() -> committed() >= published);
    }

    private long committed() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(props)) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets("email-service-normal")
                    .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            long sum = 0L;
            for (OffsetAndMetadata metadata : offsets.values()) {
                if (metadata != null) {
                    sum += metadata.offset();
                }
            }
            return sum;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return 0L;
        } catch (Exception ex) {
            return 0L;
        }
    }

    private String statusOf(String eventId) {
        return jdbc.query("SELECT status FROM send_status WHERE event_id = ?",
                (rs, row) -> rs.getString(1), eventId).stream().findFirst().orElse(null);
    }

    private String reasonOf(String eventId) {
        return jdbc.query("SELECT failure_reason FROM send_status WHERE event_id = ?",
                (rs, row) -> rs.getString(1), eventId).stream().findFirst().orElse(null);
    }

    private static int tempLeftovers() throws Exception {
        if (!Files.isDirectory(TEMP)) {
            return 0;
        }
        try (var files = Files.newDirectoryStream(TEMP, "es-att-*")) {
            int count = 0;
            for (Path ignored : files) {
                count++;
            }
            return count;
        }
    }

}
