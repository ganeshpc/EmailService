package com.company.emailservice.attachment;

import jakarta.activation.DataSource;
import jakarta.mail.EncodingAware;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * A mail attachment the SMTP library can read more than once.
 *
 * <p>Jakarta Mail sometimes reads a part twice in one send: once to measure it
 * and once to write the DATA command. A stream from S3 cannot be rewound, so a
 * second read would send a truncated file or fail. Each {@link #getInputStream()}
 * opens the temp file from the start. The file is deleted only after the send
 * call has returned, by {@link AttachmentStore#delete}.
 *
 * <p>{@link #getEncoding} returns {@code base64}. {@code MimeUtility.getEncoding}
 * otherwise reads the whole {@code DataSource} to guess 7bit versus base64.
 * With an encoding already declared, {@code DataHandler.writeTo} copies
 * {@link #getInputStream} through an 8 KB buffer and does not call the
 * {@code text/*} or {@code image/*} content handlers.
 */
public final class FileBackedSource implements DataSource, EncodingAware {

    private final File file;
    private final String fileName;
    private final String contentType;

    /**
     * @param file the temp file written by the store
     * @param fileName sanitized MIME name
     * @param contentType label for the part; not used for any security decision
     */
    public FileBackedSource(File file, String fileName, String contentType) {
        this.file = file;
        this.fileName = fileName;
        this.contentType = contentType;
    }

    /**
     * Opens the file from the first byte. A previous stream from this source is
     * not affected and is not reused.
     */
    @Override
    public InputStream getInputStream() throws IOException {
        return new FileInputStream(file);
    }

    /** Attachments are read, not written, by the mail library. */
    @Override
    public OutputStream getOutputStream() {
        throw new UnsupportedOperationException("attachment is read only");
    }

    /** @return the MIME type passed in; the mail client displays it */
    @Override
    public String getContentType() {
        return contentType;
    }

    /** @return the sanitized file name */
    @Override
    public String getName() {
        return fileName;
    }

    /**
     * The transfer encoding, so the mail library does not scan the file to choose one.
     *
     * @return {@code base64}
     */
    @Override
    public String getEncoding() {
        return "base64";
    }
}
