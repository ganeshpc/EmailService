package com.company.emailservice.attachment;

/**
 * Turns the publisher's file name and content type into safe MIME header text.
 *
 * <p>The file name is placed in the {@code Content-Disposition} header. A raw
 * name can break out of that header: a slash smuggles a path, a quote ends the
 * quoted string, and a carriage return starts a new header (for example a fake
 * {@code Bcc}). The cleaned name stays readable. The content type is only a
 * label for the mail client. Callers must not branch on it for access control.
 *
 * <p>A declared {@code type/subtype} is kept, including {@code text/*} and
 * {@code image/*}. The part is base64 and the body is a {@link java.io.File}
 * {@code DataSource}. {@code DataHandler.writeTo} then copies that source with
 * an 8 KB buffer and does not call the text or image content handlers, so the
 * bytes are not rewritten and are not loaded as a {@code String}.
 * {@code AttachmentTypeIntegrityTest} checks {@code text/plain} (LF only, plus a
 * trailing byte that is not a newline), {@code text/csv}, {@code image/png} and
 * {@code application/pdf}: the received SHA-256 matches the file and the
 * Content-Type is the declared type.
 */
public final class AttachmentNames {

    /** Used when the event omitted the type, or the value could not be a header token. */
    public static final String DEFAULT_TYPE = "application/octet-stream";

    /** Keeps a huge name from producing a huge header. Unit: characters. */
    private static final int MAX_NAME = 200;

    /** Not constructed; the file-name and content-type helpers are static. */
    private AttachmentNames() {
    }

    /**
     * Last path segment, with header-breaking characters removed.
     *
     * <p>An empty result, {@code .} and {@code ..} become {@code attachment}, so
     * the part still has a name the mail client can show.
     *
     * @param raw the event's {@code fileName}; may be null
     * @return a single-line name with no slash, quote or control character
     */
    public static String fileName(String raw) {
        String segment = raw == null ? "" : raw;
        int slash = Math.max(segment.lastIndexOf('/'), segment.lastIndexOf('\\'));
        if (slash >= 0) {
            segment = segment.substring(slash + 1);
        }
        StringBuilder kept = new StringBuilder();
        for (int i = 0; i < segment.length() && kept.length() < MAX_NAME; i++) {
            char c = segment.charAt(i);
            if (c < 0x20 || c == 0x7f || c == '"' || c == '\\' || c == '/' || c == ';'
                    || c == '\u2028' || c == '\u2029') {
                continue;
            }
            kept.append(c);
        }
        String name = kept.toString().trim();
        if (name.isEmpty() || ".".equals(name) || "..".equals(name)) {
            return "attachment";
        }
        return name;
    }

    /**
     * The event's content type when it is a single {@code type/subtype} token,
     * otherwise {@link #DEFAULT_TYPE}.
     *
     * <p>Parameters, spaces, slashes in the wrong place and control characters are
     * rejected: a {@code ;} would start a header parameter and a carriage return
     * would start a new header. The result is a label for the mail client. It is
     * not used to allow or deny anything.
     *
     * @param raw the event's {@code contentType}; may be null
     * @return {@code type/subtype}, or {@link #DEFAULT_TYPE}
     */
    public static String contentType(String raw) {
        if (raw == null) {
            return DEFAULT_TYPE;
        }
        String type = raw.trim();
        int slash = type.indexOf('/');
        if (slash <= 0 || slash != type.lastIndexOf('/') || slash == type.length() - 1 || type.length() > 120) {
            return DEFAULT_TYPE;
        }
        if (!token(type.substring(0, slash)) || !token(type.substring(slash + 1))) {
            return DEFAULT_TYPE;
        }
        return type;
    }

    /**
     * An RFC 2045 token: no spaces, no controls, no tspecials. Those characters
     * are how a content type breaks out of the Content-Type header.
     */
    private static boolean token(String value) {
        if (value.isEmpty()) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c <= 0x20 || c >= 0x7f || "()<>@,;:\\\"/[]?=".indexOf(c) >= 0) {
                return false;
            }
        }
        return true;
    }
}
