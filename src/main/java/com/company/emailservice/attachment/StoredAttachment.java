package com.company.emailservice.attachment;

import java.io.File;

/**
 * One attachment that has been streamed to a temp file and is ready to hand to SMTP.
 *
 * <p>The file holds the bytes so the mail library can read them more than once.
 * {@code fileName} is the sanitized MIME name, not the object key and not the
 * temp file's own name. {@code contentType} is the label put on the part. The
 * caller deletes {@code file} after the send returns.
 *
 * @param file temp file; the name is a random id, never the publisher's file name
 * @param fileName sanitized name for the Content-Disposition header
 * @param contentType MIME type for the part; never used to make a security decision
 */
public record StoredAttachment(File file, String fileName, String contentType) {}
