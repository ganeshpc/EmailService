package com.company.emailservice.template;

/**
 * Subject and bodies after rendering, as they would be sent.
 *
 * <p>{@code bodyHtml} has already been HTML-escaped by Handlebars where the
 * template used {@code {{name}}}, and then passed through the OWASP sanitizer.
 * {@code bodyText} is null when the template has no plain-text part. The text
 * part is not HTML, so it is not escaped and not sanitized.
 *
 * @param subject rendered subject, with no line break
 * @param bodyHtml rendered HTML after the sanitizer
 * @param bodyText rendered plain text, or null
 */
public record RenderedEmail(String subject, String bodyHtml, String bodyText) {
}
