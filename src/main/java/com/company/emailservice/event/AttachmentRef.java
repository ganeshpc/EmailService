package com.company.emailservice.event;

/**
 * One attachment reference on an event.
 *
 * <p>This is the claim check pattern. The publishing service uploads the file to
 * object storage first. The Kafka message carries only where to find it (bucket
 * and key), plus the file name, the content type and the size. It never carries
 * the bytes. Kafka messages have to stay small (the broker default is about 1 MB)
 * and an attachment may be 10 MB, so the bytes travel from S3 to SMTP later,
 * not through the topic.
 *
 * <p>{@code contentType} and {@code sizeBytes} are null when the publisher left
 * them out. The content type is a label for the mail client. Nothing security
 * relevant branches on it. {@code sizeBytes}, when present, has to match the
 * object; the parser only adds up the declared numbers.
 *
 * @param bucket object-storage bucket named in the event
 * @param key object key named in the event
 * @param fileName name the publisher wants on the mail message, before sanitizing
 * @param contentType MIME type from the event, or null
 * @param sizeBytes declared size, or null when the event omitted it
 */
public record AttachmentRef(
        String bucket,
        String key,
        String fileName,
        String contentType,
        Long sizeBytes) {}
