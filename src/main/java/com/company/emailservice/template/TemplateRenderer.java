package com.company.emailservice.template;

import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.failure.TemplateException;
import com.company.emailservice.config.TemplateSettings;
import com.company.emailservice.event.HtmlBodySanitizer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * Loads one template version and renders it.
 *
 * <p>The cache is in front of the database. A version is immutable, so a cached
 * row never needs to be dropped for freshness. A miss is not cached: the
 * publisher may register that version a moment later, and a retry should see it.
 * When the cache is full, the least recently used version is dropped.
 *
 * <p>HTML escaping and sanitizing are different. Escaping turns {@code <} into
 * {@code &lt;} so the value is text, which is what {@code {{name}}} does.
 * Sanitizing deletes tags that are not on an allow-list. Triple braces skip
 * the escape on purpose, for a value the publisher trusts. The rendered HTML
 * still goes through {@link HtmlBodySanitizer}, so a {@code <script>} in that
 * value is removed anyway. The subject is plain text: it is not escaped, and
 * a line break in it is rejected so it cannot inject a second header.
 *
 * <p>An unknown version, a template owned by another service, a missing
 * required variable, or a render that fails is a {@link TemplateException}.
 * Those are permanent. Retrying will not make the variable appear.
 */
@Component
public class TemplateRenderer {

    private final TemplateRepository repository;
    private final TemplateEngine engine;
    private final HtmlBodySanitizer sanitizer;
    private final TemplateSettings settings;
    private final EmailServiceProperties properties;
    private final Map<Key, StoredTemplate> cache;

    /**
     * @param repository database reads
     * @param engine Handlebars, with partials and extra helpers turned off
     * @param sanitizer OWASP allow-list applied to the rendered HTML
     * @param settings cache size and the subject and text caps
     * @param properties the 500 KB HTML cap
     */
    public TemplateRenderer(
            TemplateRepository repository,
            TemplateEngine engine,
            HtmlBodySanitizer sanitizer,
            TemplateSettings settings,
            EmailServiceProperties properties) {
        this.repository = repository;
        this.engine = engine;
        this.sanitizer = sanitizer;
        this.settings = settings;
        this.properties = properties;
        int maxEntries = settings.getCacheSize();
        this.cache = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
            /** Drops the least recently used version once the cache is past its cap. */
            @Override
            protected boolean removeEldestEntry(Map.Entry<Key, StoredTemplate> eldest) {
                return size() > maxEntries;
            }
        });
    }

    /**
     * Renders one version for {@code sourceService}. The caller must be the owner.
     * Preview uses the API caller's name. The Kafka path uses the event's
     * {@code sourceService}.
     *
     * @param sourceService the service asking to render
     * @param templateId template id from the event or the path
     * @param version template version
     * @param data values for the template; null is treated as empty
     * @return subject, sanitized HTML, and text as they would be sent
     * @throws TemplateException when the version cannot be rendered
     */
    public RenderedEmail render(String sourceService, String templateId, int version, Map<String, Object> data) {
        StoredTemplate template = load(templateId, version);
        if (template == null) {
            throw new TemplateException("unknown template " + label(templateId) + " version " + version);
        }
        if (!template.owningService().equals(sourceService)) {
            throw new TemplateException(
                    "template " + label(templateId) + " version " + version + " belongs to another service");
        }
        Map<String, Object> values = data == null ? Map.of() : data;
        List<String> missing = missing(template.requiredVariables(), values);
        if (!missing.isEmpty()) {
            throw new TemplateException("missing required variables: " + String.join(", ", missing));
        }
        String subject = applyPlain(template.subject(), values);
        if (subject.isBlank()) {
            throw new TemplateException("rendered subject is empty");
        }
        if (subject.indexOf('\r') >= 0 || subject.indexOf('\n') >= 0) {
            throw new TemplateException("rendered subject contains a line break");
        }
        if (subject.length() > settings.getMaxSubjectChars()) {
            throw new TemplateException(
                    "rendered subject is " + subject.length() + " characters, the maximum is "
                            + settings.getMaxSubjectChars());
        }
        String html = applyHtml(template.bodyHtml(), values);
        if (html.isBlank()) {
            throw new TemplateException("rendered body is empty");
        }
        int maxBody = properties.limits.maxBodyBytes;
        checkBytes("rendered body", html, maxBody);
        String safeHtml = sanitizer.sanitize(html);
        checkBytes("rendered body", safeHtml, maxBody);
        String text = null;
        if (template.bodyText() != null) {
            text = applyPlain(template.bodyText(), values);
            checkBytes("rendered text", text, settings.getMaxTextBytes());
        }
        return new RenderedEmail(subject, safeHtml, text);
    }

    /**
     * Cache first, then the database. Only a hit is stored. Two threads can
     * both miss and both read; they store the same immutable row.
     */
    private StoredTemplate load(String templateId, int version) {
        if (templateId == null || templateId.length() > TemplateRules.MAX_ID_LENGTH || version < 1) {
            return null;
        }
        Key key = new Key(templateId, version);
        StoredTemplate cached = cache.get(key);
        if (cached != null) {
            return cached;
        }
        StoredTemplate loaded = repository.find(templateId, version).orElse(null);
        if (loaded == null) {
            return null;
        }
        cache.put(key, loaded);
        return loaded;
    }

    /** Renders a subject or text part, and turns a rejected template into a permanent failure. */
    private String applyPlain(String source, Map<String, Object> data) {
        try {
            return engine.renderPlain(source, data);
        } catch (TemplateRejectedException ex) {
            throw new TemplateException(ex.getMessage());
        }
    }

    /** Renders the HTML part, and turns a rejected template into a permanent failure. */
    private String applyHtml(String source, Map<String, Object> data) {
        try {
            return engine.renderHtml(source, data);
        } catch (TemplateRejectedException ex) {
            throw new TemplateException(ex.getMessage());
        }
    }

    /** Required names the event omitted or sent as null, sorted so the reason stays stable. */
    private static List<String> missing(List<String> required, Map<String, Object> data) {
        List<String> missing = new ArrayList<>();
        for (String name : required) {
            if (!data.containsKey(name) || data.get(name) == null) {
                missing.add(name);
            }
        }
        Collections.sort(missing);
        return missing;
    }

    /** Rejects a rendered part over its byte cap, which a retry would not shrink. */
    private static void checkBytes(String what, String value, int max) {
        int bytes = value.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > max) {
            throw new TemplateException(what + " is " + bytes + " bytes, the maximum is " + max);
        }
    }

    /**
     * Keeps a huge or multi-line id out of the status row and the log.
     */
    private static String label(String templateId) {
        if (templateId == null || templateId.isBlank()) {
            return "";
        }
        String flat = templateId.replace('\r', ' ').replace('\n', ' ');
        return flat.length() <= TemplateRules.MAX_ID_LENGTH ? flat : flat.substring(0, TemplateRules.MAX_ID_LENGTH);
    }

    /** Cache key. The version is part of it so a new version does not reuse an older row. */
    private record Key(String templateId, int version) {
    }
}
