package com.company.emailservice.template;

import java.util.List;

/**
 * A template version that has passed validation and is ready to insert.
 *
 * <p>{@code bodyText} is null when the caller omitted the plain-text part.
 * The version number is not here. The database assigns it under a row lock
 * so two callers cannot take the same number.
 *
 * @param subject subject template
 * @param bodyHtml HTML template
 * @param bodyText plain-text template, or null
 * @param requiredVariables declared names; may be empty, never null
 */
public record TemplateDraft(
        String subject,
        String bodyHtml,
        String bodyText,
        List<String> requiredVariables) {
}
