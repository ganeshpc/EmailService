package com.company.emailservice.event;

import java.util.regex.Pattern;

/**
 * Hides mailbox addresses in log lines.
 *
 * <p>The service must not log a body or a full recipient list. A single address,
 * when one has to appear (the sender, or an address inside an SMTP error), is
 * reduced to its first character, three stars, and the domain: {@code g***@example.com}.
 * The domain stays so an operator can see which site was involved. The local part
 * does not, because that is the personal part.
 */
public final class EmailAddressMasker {

    /**
     * A practical match for an address inside free text. It is not the validator;
     * the schema does that. This only finds addresses that leaked into a message
     * so we can mask them before logging.
     */
    private static final Pattern ADDRESS = Pattern.compile(
            "[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}");

    private EmailAddressMasker() {
        // Static helpers only.
    }

    /**
     * Masks one address.
     *
     * @param address a mailbox, or null
     * @return the masked form, {@code (none)} when there is no address, or {@code ***}
     *     when the text is not shaped like a mailbox
     */
    public static String mask(String address) {
        if (address == null || address.isBlank()) {
            return "(none)";
        }
        int at = address.indexOf('@');
        if (at <= 0 || at == address.length() - 1) {
            return "***";
        }
        return address.charAt(0) + "***" + address.substring(at);
    }

    /**
     * Masks every address-shaped token in a block of text, such as an SMTP error.
     *
     * @param text text that might contain addresses; null becomes an empty string
     * @return the same text with each address passed through {@link #mask(String)}
     */
    public static String maskEmailsIn(String text) {
        if (text == null || text.isEmpty()) {
            return "";
        }
        return ADDRESS.matcher(text).replaceAll(match -> mask(match.group()));
    }
}
