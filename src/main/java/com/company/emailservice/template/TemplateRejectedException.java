package com.company.emailservice.template;

/**
 * The template a caller tried to register is not acceptable.
 *
 * <p>The message is a sentence for the 400 problem document: a bad id, a size,
 * a variable list, a partial, or a template that does not compile. It is not a
 * stack trace and it does not include the template body.
 */
public class TemplateRejectedException extends RuntimeException {

    /**
     * @param message why registration was refused
     */
    public TemplateRejectedException(String message) {
        super(message);
    }
}
