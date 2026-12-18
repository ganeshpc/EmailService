package com.company.emailservice.status;

import com.company.emailservice.config.EmailServiceProperties;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/**
 * Mints the Message-ID header for one event.
 *
 * <p>Publishers do not supply this value. The shape is {@code <uuid@domain>},
 * which is an RFC 5322 msg-id: angle brackets, a left-hand atom, {@code @},
 * and a hostname. The domain is {@code email-service.smtp.message-id-domain}
 * when that property is set. Otherwise it is the domain of the configured
 * from address. A value that is not a hostname fails here, during construction,
 * so the process refuses to start instead of emitting ids a mailbox cannot parse.
 *
 * <p>The bean is immutable. {@link #generate()} is safe to call from every
 * consumer thread.
 */
@Component
public class MessageIds {

    /**
     * A DNS hostname: dot-separated labels, each 1 to 63 characters, letters,
     * digits and hyphens, not starting or ending with a hyphen. The whole name
     * is at most 253 characters. Single-label names such as {@code localhost}
     * are allowed. Underscores, spaces and a trailing dot are not.
     */
    private static final Pattern HOSTNAME = Pattern.compile(
            "(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
                    + "(?:\\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*");

    private final String domain;

    /**
     * Resolves and checks the domain once. A bad value throws, and Spring
     * aborts startup.
     *
     * @param properties SMTP settings, including the optional domain and the from address
     */
    public MessageIds(EmailServiceProperties properties) {
        EmailServiceProperties.Smtp smtp = properties.smtp;
        String configured = smtp.messageIdDomain;
        if (configured == null || configured.isBlank()) {
            domain = requireHostname(
                    domainOf(smtp.fromAddress),
                    "the domain of email-service.smtp.from-address is not a hostname "
                            + "that can go in a Message-ID");
        } else {
            domain = requireHostname(
                    configured.trim(),
                    "email-service.smtp.message-id-domain must be a hostname");
        }
    }

    /**
     * A new random id. The caller stores it before the first send and reuses
     * that stored value on every later attempt. Two calls do not match, which
     * is what a fresh row after the old one has expired needs.
     *
     * @return {@code <uuid@domain>}, lowercase hex, angle brackets included
     */
    public String generate() {
        return "<" + UUID.randomUUID() + "@" + domain + ">";
    }

    /** @return the hostname this process puts after the {@code @} */
    public String domain() {
        return domain;
    }

    /**
     * The part of a from address after the last {@code @}. A display-name form
     * such as {@code Notifications <notify@host>} keeps only the host.
     *
     * @param fromAddress the configured sender
     * @return the domain text, not yet checked as a hostname
     */
    static String domainOf(String fromAddress) {
        if (fromAddress == null || fromAddress.isBlank()) {
            throw new IllegalStateException(
                    "email-service.smtp.from-address is required to derive the Message-ID domain");
        }
        int at = fromAddress.lastIndexOf('@');
        if (at < 0 || at == fromAddress.length() - 1) {
            throw new IllegalStateException(
                    "email-service.smtp.from-address has no domain to use as the Message-ID domain");
        }
        String domain = fromAddress.substring(at + 1).trim();
        if (domain.endsWith(">")) {
            domain = domain.substring(0, domain.length() - 1).trim();
        }
        return domain;
    }

    /**
     * Rejects anything that is not a plausible hostname. The rejected text is
     * shortened so a huge value cannot fill the startup log.
     *
     * @param domain candidate hostname
     * @param problem start of the error, naming the property the operator should fix
     * @return the same domain when it matches
     */
    private static String requireHostname(String domain, String problem) {
        if (domain != null && HOSTNAME.matcher(domain).matches()) {
            return domain;
        }
        throw new IllegalStateException(problem + ": \"" + shown(domain) + "\"");
    }

    /** At most 80 characters of a bad value, so the exception stays readable. */
    private static String shown(String value) {
        if (value == null) {
            return "";
        }
        return value.length() > 80 ? value.substring(0, 80) + "..." : value;
    }
}
