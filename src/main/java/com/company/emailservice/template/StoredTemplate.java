package com.company.emailservice.template;

import java.time.Instant;
import java.util.List;

/**
 * One immutable template version as it was registered.
 *
 * <p>{@code bodyText} is null when the publisher did not send a plain-text part.
 * {@code requiredVariables} is the list the publisher declared, in that order.
 * An event must supply every name or it fails before send.
 *
 * @param templateId slug, such as {@code order-shipped}
 * @param version server-assigned version, starting at 1
 * @param owningService the service that claimed the id
 * @param subject subject template, not yet rendered
 * @param bodyHtml HTML template, not yet rendered
 * @param bodyText plain-text template, or null
 * @param requiredVariables names the event data must contain
 * @param createdAt when this version was inserted; it does not change
 */
public record StoredTemplate(
        String templateId,
        int version,
        String owningService,
        String subject,
        String bodyHtml,
        String bodyText,
        List<String> requiredVariables,
        Instant createdAt) {
}
