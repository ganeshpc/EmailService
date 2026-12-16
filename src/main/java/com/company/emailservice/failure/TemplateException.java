package com.company.emailservice.failure;

/**
 * An event's template cannot be rendered, and retrying will not fix it.
 *
 * <p>Unknown template, unknown version, a template owned by another service,
 * a missing required variable, a subject with a line break, or a rendered body
 * over the size cap. The message names the template id and the missing variable
 * names. It does not include the rendered body.
 */
public class TemplateException extends RuntimeException {

    /**
     * @param message why rendering stopped
     */
    public TemplateException(String message) {
        super(message);
    }
}
