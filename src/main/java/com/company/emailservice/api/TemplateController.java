package com.company.emailservice.api;

import com.company.emailservice.template.RegisteredVersion;
import com.company.emailservice.template.RenderedEmail;
import com.company.emailservice.template.StoredTemplate;
import com.company.emailservice.template.TemplateDraft;
import com.company.emailservice.failure.TemplateException;
import com.company.emailservice.template.TemplateEngine;
import com.company.emailservice.template.TemplateIdTakenException;
import com.company.emailservice.template.TemplateRejectedException;
import com.company.emailservice.template.TemplateRenderer;
import com.company.emailservice.template.TemplateRepository;
import com.company.emailservice.template.TemplateRules;
import java.net.URI;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * Registry for immutable template versions.
 *
 * <p>Who may call: the service named by the authentication (a JWT claim, or the
 * role mapped in {@code gateway-iam} mode). The first
 * {@code POST} of an id claims it for that service. Later versions are
 * owner-only. The server assigns the version number (the first is 1, then
 * one more than the highest stored). The caller does not send a number, so
 * two registrations cannot collide on one.
 *
 * <p>Another service posting to an id that is already claimed gets 409. The
 * detail says the id is taken and does not name the owner. A publisher needs
 * that answer so they can pick a different slug. GET and preview are different:
 * a non-owner and a missing version are both 404 with the same body, so the
 * response does not include another team's subject or HTML.
 *
 * <p>There is no update and no delete. A change is a new version. An event
 * already in Kafka names the version it should render, and that row stays.
 */
@RestController
public class TemplateController {

    private static final Logger log = LoggerFactory.getLogger(TemplateController.class);

    private static final String NOT_VISIBLE = "No template for that id and version.";

    private static final String TAKEN = "template id is already claimed by another service";

    private final TemplateRules rules;
    private final TemplateEngine engine;
    private final TemplateRepository repository;
    private final TemplateRenderer renderer;

    /**
     * @param rules id, size and variable checks
     * @param engine compile check, partials and helpers
     * @param repository insert and read
     * @param renderer preview, the same path a send uses
     */
    public TemplateController(
            TemplateRules rules,
            TemplateEngine engine,
            TemplateRepository repository,
            TemplateRenderer renderer) {
        this.rules = rules;
        this.engine = engine;
        this.repository = repository;
        this.renderer = renderer;
    }

    /**
     * Registers the next immutable version of {@code templateId}.
     *
     * <p>Input: path id, and a JSON body with {@code subject}, {@code bodyHtml},
     * optional {@code bodyText}, and {@code requiredVariables}. The caller is
     * the token's service name. Output: 201, the new version, and
     * {@code Location: /templates/{id}/versions/{version}}. Errors: 400 when the
     * id, the sizes, the variable list, or the template text is rejected, or the
     * service name is longer than 64 characters; 401 with no usable token; 409
     * when another service already owns the id.
     *
     * @param templateId slug to claim or extend
     * @param body the version to store
     * @param authentication caller; the name is the service
     * @return the version that was inserted
     */
    @PostMapping("/templates/{templateId}/versions")
    public ResponseEntity<RegisteredVersion> register(
            @PathVariable String templateId,
            @RequestBody RegistrationBody body,
            Authentication authentication) {
        String caller = service(authentication);
        RegisteredVersion created;
        try {
            rules.validateId(templateId);
            TemplateDraft draft = rules.draft(
                    body.subject(), body.bodyHtml(), body.bodyText(), body.requiredVariables());
            engine.check(draft.subject());
            engine.check(draft.bodyHtml());
            if (draft.bodyText() != null) {
                engine.check(draft.bodyText());
            }
            created = repository.register(caller, templateId, draft);
        } catch (TemplateRejectedException ex) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, ex.getMessage());
        } catch (TemplateIdTakenException ex) {
            throw new QueryProblem(HttpStatus.CONFLICT, TAKEN);
        }
        log.info("registered templateId={} version={} owningService={}",
                created.templateId(), created.version(), created.owningService());
        return ResponseEntity.created(URI.create(
                        "/templates/" + created.templateId() + "/versions/" + created.version()))
                .body(created);
    }

    /**
     * Reads one version. Owner only.
     *
     * <p>Input: path id and version. Output: the stored template, including the
     * subject and bodies as registered, not rendered. Errors: 400 for a bad id,
     * a version below 1, or a service name longer than 64 characters; 401; 404
     * for a missing version or another service's template (same body either way).
     *
     * @param templateId template id
     * @param version version number
     * @param authentication caller
     * @return the stored version
     */
    @GetMapping("/templates/{templateId}/versions/{version}")
    public StoredTemplate read(
            @PathVariable String templateId,
            @PathVariable int version,
            Authentication authentication) {
        return owned(templateId, version, service(authentication));
    }

    /**
     * Renders a version with sample data and returns the subject and bodies as
     * they would be sent. Nothing is mailed.
     *
     * <p>Input: path id and version, and {@code {"data": { ... }}}. Output:
     * {@code subject}, {@code bodyHtml} and {@code bodyText}. Errors: 400 for a
     * bad id, a version below 1, a service name longer than 64 characters, a
     * missing required name, or a rejected rendered subject or body; 401; 404
     * for a missing version or another service's template.
     *
     * @param templateId template id
     * @param version version number
     * @param body sample data; {@code data} may be omitted
     * @param authentication caller
     * @return the rendered email
     */
    @PostMapping("/templates/{templateId}/versions/{version}/preview")
    public RenderedEmail preview(
            @PathVariable String templateId,
            @PathVariable int version,
            @RequestBody(required = false) PreviewBody body,
            Authentication authentication) {
        String caller = service(authentication);
        owned(templateId, version, caller);
        Map<String, Object> data = body == null || body.data() == null ? Map.of() : body.data();
        try {
            return renderer.render(caller, templateId, version, data);
        } catch (TemplateException ex) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, ex.getMessage());
        }
    }

    /**
     * The row when this caller owns it. A miss and a non-owner are the same 404.
     */
    private StoredTemplate owned(String templateId, int version, String caller) {
        if (version < 1) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, "version must be at least 1");
        }
        try {
            rules.validateId(templateId);
        } catch (TemplateRejectedException ex) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, ex.getMessage());
        }
        StoredTemplate stored = repository.find(templateId, version).orElse(null);
        if (stored == null || !caller.equals(stored.owningService())) {
            throw new QueryProblem(HttpStatus.NOT_FOUND, NOT_VISIBLE);
        }
        return stored;
    }

    /** Caller from the token; a name over 64 characters cannot fit {@code owning_service}. */
    private static String service(Authentication authentication) {
        String name = authentication.getName();
        if (name.length() > 64) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, "service name is longer than 64 characters");
        }
        return name;
    }

    /**
     * Body of {@code POST /templates/{id}/versions}.
     *
     * @param subject subject template
     * @param bodyHtml HTML template
     * @param bodyText plain-text template, or null
     * @param requiredVariables names the event must supply; the field is required
     */
    public record RegistrationBody(
            String subject,
            String bodyHtml,
            String bodyText,
            List<String> requiredVariables) {
    }

    /**
     * Body of the preview call. {@code data} is the same object an event would carry.
     *
     * @param data sample values; null is treated as empty
     */
    public record PreviewBody(Map<String, Object> data) {
    }
}
