package com.company.emailservice.template;

/**
 * Another service already claimed this template id.
 *
 * <p>The first registration inserts the owner row. A later registration from a
 * different service finds that row and stops. The API turns this into 409 so
 * the caller knows the id is taken and can pick another one. The message does
 * not name the owning service.
 */
public class TemplateIdTakenException extends RuntimeException {

    /**
     * @param templateId the id that is already claimed
     */
    public TemplateIdTakenException(String templateId) {
        super(templateId);
    }
}
