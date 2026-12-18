package com.company.emailservice.template;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.TemplateSettings;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/**
 * Checks a template id and a registration body before anything is stored.
 *
 * <p>The id is a slug ({@code order-shipped}): lowercase letters, digits and
 * single hyphens, at most 64 characters, which is the owner column. A path,
 * a space or an uppercase letter is rejected so an id cannot smuggle a header
 * or a file name. Variable names are the same kind of token Handlebars looks
 * up, and they must not be helper names.
 */
@Component
public class TemplateRules {

    /** Matches the {@code template_id} column. Unit: characters. */
    public static final int MAX_ID_LENGTH = 64;

    private static final int MAX_VARIABLES = 50;

    private static final int MAX_NAME_LENGTH = 64;

    private static final Pattern ID = Pattern.compile("[a-z0-9]+(-[a-z0-9]+)*");

    private static final Pattern NAME = Pattern.compile("[A-Za-z][A-Za-z0-9]*");

    /** Helper names, so a required variable cannot hide a helper call. */
    private static final Set<String> RESERVED = Set.of(
            "if", "unless", "each", "with",
            "log", "lookup", "block", "partial", "precompile", "embedded", "i18n", "i18nJs",
            "this", "true", "false");

    private final TemplateSettings templates;
    private final EmailServiceProperties properties;

    /**
     * @param templates subject and text caps
     * @param properties the 500 KB HTML cap
     */
    public TemplateRules(TemplateSettings templates, EmailServiceProperties properties) {
        this.templates = templates;
        this.properties = properties;
    }

    /**
     * @param templateId path id
     * @throws TemplateRejectedException when the id is not a slug
     */
    public void validateId(String templateId) {
        if (templateId == null
                || templateId.length() > MAX_ID_LENGTH
                || !ID.matcher(templateId).matches()) {
            throw new TemplateRejectedException(
                    "template id must be a lowercase slug of at most " + MAX_ID_LENGTH + " characters");
        }
    }

    /**
     * Checks sizes and the variable list, and normalizes a blank text part to null.
     *
     * @param subject subject template
     * @param bodyHtml HTML template
     * @param bodyText plain-text template, or null when omitted
     * @param requiredVariables declared names; the field itself is required
     * @return the draft to insert
     * @throws TemplateRejectedException when a check fails
     */
    public TemplateDraft draft(String subject, String bodyHtml, String bodyText, List<String> requiredVariables) {
        if (subject == null || subject.isBlank()) {
            throw new TemplateRejectedException("subject is required");
        }
        if (subject.indexOf('\r') >= 0 || subject.indexOf('\n') >= 0) {
            throw new TemplateRejectedException("subject must not contain a line break");
        }
        if (subject.length() > templates.getMaxSubjectChars()) {
            throw new TemplateRejectedException(
                    "subject is " + subject.length() + " characters, the maximum is "
                            + templates.getMaxSubjectChars());
        }
        if (bodyHtml == null || bodyHtml.isBlank()) {
            throw new TemplateRejectedException("bodyHtml is required");
        }
        int htmlBytes = bodyHtml.getBytes(StandardCharsets.UTF_8).length;
        int htmlMax = properties.limits.maxBodyBytes;
        if (htmlBytes > htmlMax) {
            throw new TemplateRejectedException(
                    "bodyHtml is " + htmlBytes + " bytes, the maximum is " + htmlMax);
        }
        String text = bodyText == null || bodyText.isBlank() ? null : bodyText;
        if (text != null) {
            int textBytes = text.getBytes(StandardCharsets.UTF_8).length;
            if (textBytes > templates.getMaxTextBytes()) {
                throw new TemplateRejectedException(
                        "bodyText is " + textBytes + " bytes, the maximum is " + templates.getMaxTextBytes());
            }
        }
        return new TemplateDraft(subject, bodyHtml, text, names(requiredVariables));
    }

    /**
     * A missing list is a 400, not "no required variables". An empty list is
     * allowed: the template then renders with whatever data the event sends.
     */
    private static List<String> names(List<String> requiredVariables) {
        if (requiredVariables == null) {
            throw new TemplateRejectedException("requiredVariables is required");
        }
        if (requiredVariables.size() > MAX_VARIABLES) {
            throw new TemplateRejectedException(
                    "requiredVariables has more than " + MAX_VARIABLES + " names");
        }
        Set<String> seen = new HashSet<>();
        for (String name : requiredVariables) {
            if (name == null || name.length() > MAX_NAME_LENGTH || !NAME.matcher(name).matches()) {
                throw new TemplateRejectedException("required variable is not a name: " + clip(name));
            }
            if (RESERVED.contains(name)) {
                throw new TemplateRejectedException("required variable is not a name: " + name);
            }
            if (!seen.add(name)) {
                throw new TemplateRejectedException("requiredVariables contains a duplicate: " + name);
            }
        }
        return List.copyOf(requiredVariables);
    }

    /** Shortens a rejected name so the error text stays one short line. */
    private static String clip(String name) {
        if (name == null) {
            return "";
        }
        String flat = name.replace('\r', ' ').replace('\n', ' ');
        return flat.length() <= 40 ? flat : flat.substring(0, 40);
    }
}
