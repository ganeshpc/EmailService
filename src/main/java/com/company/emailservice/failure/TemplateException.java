package com.company.emailservice.failure;

/**
 * The template slice throws this for an unknown template or missing variables.
 *
 * <p>Nothing raises it yet. Both cases are permanent: retrying will not make a
 * missing template or a missing variable appear. The message should name the
 * template id and the missing variable names, not the rendered body.
 */
public class TemplateException extends RuntimeException {

    /**
     * @param message why rendering stopped
     */
    public TemplateException(String message) {
        super(message);
    }
}
