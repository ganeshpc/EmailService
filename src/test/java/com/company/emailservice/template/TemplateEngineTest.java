package com.company.emailservice.template;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.company.emailservice.event.HtmlBodySanitizer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Handlebars limits: escaping, the allowed helpers, and no partial file reads.
 */
class TemplateEngineTest {

    private final TemplateEngine engine = new TemplateEngine();

    /**
     * Scenario: a value contains an HTML tag.
     * Expected: {@code {{name}}} escapes it. {@code {{{note}}}} does not, and the
     * sanitizer then removes the script. The classpath file {@code secret.hbs}
     * is the tripwire: a partial must not return its text.
     */
    @Test
    void escapesByDefaultAndDoesNotReadPartials() throws Exception {
        String secret = new String(
                getClass().getResourceAsStream("/secret.hbs").readAllBytes(), StandardCharsets.UTF_8);
        assertThat(secret).contains("SECRET_FILE_CONTENTS");

        String html = engine.renderHtml("<p>Hi {{name}}</p>", Map.of("name", "<b>Ganesh</b>"));
        assertThat(html).contains("&lt;b&gt;").doesNotContain("<b>");

        String raw = engine.renderHtml("{{{note}}}", Map.of("note", "<script>alert(1)</script>"));
        assertThat(raw).contains("<script>");
        String safe = new HtmlBodySanitizer().sanitize(raw);
        assertThat(safe).doesNotContain("<script").doesNotContain("alert");

        assertThat(engine.renderPlain("Hi {{name}}", Map.of("name", "<b>"))).isEqualTo("Hi <b>");

        assertThatThrownBy(() -> engine.renderHtml("Hello {{> secret}}", Map.of()))
                .hasMessageContaining("partial")
                .hasMessageNotContaining("SECRET_FILE_CONTENTS");
    }

    /**
     * Scenario: if, unless, each and with.
     * Expected: they render. log, a subexpression and a decorator are rejected.
     */
    @Test
    void allowsOnlyTheLogicLightHelpers() {
        String html = engine.renderHtml(
                "{{#if ok}}Y{{/if}}{{#unless ok}}N{{/unless}}{{#each items}}{{this}}{{/each}}{{#with person}}{{city}}{{/with}}",
                Map.of("ok", true, "items", List.of("a", "b"), "person", Map.of("city", "Pune")));
        assertThat(html).isEqualTo("YabPune");

        assertThatThrownBy(() -> engine.check("{{log name}}")).hasMessageContaining("not allowed");
        assertThatThrownBy(() -> engine.check("{{#if (eq a b)}}x{{/if}}")).hasMessageContaining("not allowed");
        assertThatThrownBy(() -> engine.check("{{#if name}}")).hasMessageContaining("does not compile");
    }
}
