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
 * <p>Escaping and sanitizing are different. Escaping turns {@code <} into {@code &lt;}
 * so a value shows up as text. That is what {@code {{name}}} does in a template.
 * Sanitizing keeps ordinary formatting and deletes tags that are not on the
 * allow-list. Triple braces skip the escape. This sanitizer still runs on the
 * finished HTML, so a {@code <script>} in that value is removed. Full-content
 * HTML, which the publisher already wrote, takes only this path.
 *
 * <p>Escaping is Handlebars in {@link com.company.emailservice.template.TemplateEngine};
 * this class is the sanitizer. See docs/concepts.md, "HTML escaping and sanitizing".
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
