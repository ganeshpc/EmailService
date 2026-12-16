package com.company.emailservice.event;

import org.owasp.html.PolicyFactory;
import org.owasp.html.Sanitizers;
import org.springframework.stereotype.Component;

/**
 * Strips dangerous HTML from a full-content body before it is sent.
 *
 * <p>Publishers send HTML we did not write. A body can carry a {@code <script>} or
 * an event handler such as {@code onclick}, which would run in the reader's mail
 * client. Sanitizing is not the same as escaping. Escaping would show the tags as
 * text. Sanitizing keeps ordinary formatting (paragraphs, bold, links, tables) and
 * deletes the tags and attributes that are not on the allow-list. Scripts are not
 * on that list, so the tag and the text inside it are both removed. Event-handler
 * attributes are not on it either, so {@code onclick} is removed and the element
 * stays.
 *
 * <p>Template mode is different and is not built yet: template values are HTML-escaped
 * by the template engine, and this sanitizer is only for the finished HTML a publisher
 * already rendered.
 */
@Component
public class HtmlBodySanitizer {

    /**
     * Allow-list of elements a normal email needs. No scripts, no event handlers,
     * no {@code javascript:} URLs. The policy is stateless and safe to reuse.
     */
    private static final PolicyFactory POLICY = Sanitizers.FORMATTING
            .and(Sanitizers.BLOCKS)
            .and(Sanitizers.LINKS)
            .and(Sanitizers.TABLES);

    /**
     * Returns HTML that is safe to put in the message.
     *
     * @param html the publisher's {@code bodyHtml}; validation has already capped its size
     * @return the sanitized HTML, which may be shorter than the input
     */
    public String sanitize(String html) {
        return POLICY.sanitize(html);
    }
}
