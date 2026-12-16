package com.company.emailservice.template;

import com.company.emailservice.failure.TemplateException;
import com.github.jknack.handlebars.Context;
import com.github.jknack.handlebars.Decorator;
import com.github.jknack.handlebars.EscapingStrategy;
import com.github.jknack.handlebars.Handlebars;
import com.github.jknack.handlebars.Helper;
import com.github.jknack.handlebars.TagType;
import com.github.jknack.handlebars.Template;
import com.github.jknack.handlebars.context.MapValueResolver;
import com.github.jknack.handlebars.io.TemplateLoader;
import com.github.jknack.handlebars.io.TemplateSource;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/**
 * Compiles and renders a template with Handlebars.java.
 *
 * <p>Handlebars is logic-light: {@code {{#if}}}, {@code {{#unless}}},
 * {@code {{#each}}} and {@code {{#with}}} are the only helpers. There is no
 * way to run Java or JavaScript from a template. Partials ({@code {{> name}}})
 * are rejected, and the loader they would use throws instead of reading the
 * classpath or the disk. The default Handlebars loader would read a
 * {@code .hbs} file; this one never does.
 *
 * <p>Values are looked up only as map keys. On Java 21 the library would
 * otherwise call public methods on a value ({@code getClass}, and so on).
 * Event data is a JSON object, so a map lookup is the whole model.
 *
 * <p>{@link #renderHtml} HTML-escapes {@code {{name}}}. {@code {{{name}}}} and
 * {@code {{& name}}} do not escape; the sanitizer runs on that HTML later.
 * {@link #renderPlain} does not escape, because a subject and a text part are
 * not HTML. A {@code <} in a name would otherwise become {@code &lt;} in the
 * subject line.
 *
 * <p>See docs/concepts.md, "HTML escaping and sanitizing": this class escapes,
 * and {@link com.company.emailservice.event.HtmlBodySanitizer} sanitizes.
 */
@Component
public class TemplateEngine {

    private static final Pattern PARTIAL = Pattern.compile("\\{\\{[~\\s]*#?[~\\s]*>");

    private static final Pattern DECORATOR = Pattern.compile("\\{\\{[~\\s]*#?[~\\s]*\\*");

    private static final Pattern SUBEXPRESSION = Pattern.compile("\\{\\{[^}]*\\(");

    /** Helpers the library registers that this service does not allow. */
    private static final List<String> BANNED = List.of(
            "log", "lookup", "block", "partial", "precompile", "embedded", "i18n", "i18nJs");

    private static final Set<String> BANNED_NAMES = Set.copyOf(BANNED);

    private final Handlebars html;

    private final Handlebars plain;

    /**
     * Builds two engines that share the refusing loader and the helper limits.
     * One escapes HTML. One does not.
     */
    public TemplateEngine() {
        this.html = lockDown(new Handlebars(new RefusingLoader()));
        this.plain = lockDown(new Handlebars(new RefusingLoader()).with(EscapingStrategy.NOOP));
    }

    /**
     * Rejects a template that uses a partial, a decorator, a subexpression, a
     * banned helper, or that does not compile. Called at registration and again
     * before every render, so a row written some other way still cannot load a file.
     *
     * @param source subject, HTML or text template
     * @throws TemplateRejectedException when the source is not allowed
     */
    public void check(String source) {
        if (source == null) {
            throw new TemplateRejectedException("template is empty");
        }
        if (PARTIAL.matcher(source).find()) {
            throw new TemplateRejectedException("partials are not allowed");
        }
        if (DECORATOR.matcher(source).find()) {
            throw new TemplateRejectedException("decorators are not allowed");
        }
        if (SUBEXPRESSION.matcher(source).find()) {
            throw new TemplateRejectedException(
                    "helpers beyond if, unless, each and with are not allowed");
        }
        Template compiled;
        try {
            compiled = html.compileInline(source);
        } catch (IOException | RuntimeException ex) {
            throw new TemplateRejectedException("template does not compile: " + clip(ex));
        }
        for (String name : compiled.collect(
                TagType.SECTION, TagType.VAR, TagType.AMP_VAR, TagType.TRIPLE_VAR,
                TagType.STAR_VAR, TagType.START_SECTION, TagType.SUB_EXPRESSION)) {
            if (BANNED_NAMES.contains(name)) {
                throw new TemplateRejectedException("helper is not allowed: " + name);
            }
        }
    }

    /**
     * Renders HTML. {@code {{name}}} is escaped. {@code {{{name}}}} is not.
     *
     * @param source HTML template that has passed {@link #check}, or will now
     * @param data JSON object used as the Handlebars context; null is an empty map
     * @return the rendered HTML, before the sanitizer
     */
    public String renderHtml(String source, Map<String, Object> data) {
        return apply(html, source, data);
    }

    /**
     * Renders a subject or a plain-text part without HTML escaping.
     *
     * @param source text template
     * @param data JSON object; null is an empty map
     * @return the rendered text
     */
    public String renderPlain(String source, Map<String, Object> data) {
        return apply(plain, source, data);
    }

    /**
     * Checks, compiles and applies. A banned helper that the check missed still
     * throws, because those helpers were replaced with ones that refuse to run.
     */
    private String apply(Handlebars engine, String source, Map<String, Object> data) {
        check(source);
        try {
            Context context = Context.newBuilder(data == null ? Map.of() : data)
                    .resolver(MapValueResolver.INSTANCE)
                    .build();
            return engine.compileInline(source).apply(context);
        } catch (TemplateRejectedException ex) {
            throw ex;
        } catch (IOException | RuntimeException ex) {
            throw new TemplateException("template could not be rendered: " + clip(ex));
        }
    }

    /**
     * Turns off every built-in helper except if, unless, each and with, and
     * replaces the inline decorator. The library registers log, lookup, partial,
     * block and a JavaScript precompile helper; those can read the environment
     * or compose templates. Replacing them means a missed scan still cannot run them.
     */
    private static Handlebars lockDown(Handlebars handlebars) {
        for (String name : BANNED) {
            handlebars.registerHelper(name, refused(name));
        }
        handlebars.registerDecorator("inline", refusedDecorator());
        return handlebars;
    }

    /** Throws if a banned helper runs, so a missed scan still cannot do the library's work. */
    private static Helper<Object> refused(String name) {
        return (context, options) -> {
            throw new IllegalStateException("helper is not allowed: " + name);
        };
    }

    /** Stand-in for the inline decorator, so it cannot pull in another template. */
    private static Decorator refusedDecorator() {
        return (fn, options) -> {
            throw new IllegalStateException("decorators are not allowed");
        };
    }

    /**
     * One line, capped, so a parse error cannot store the whole template.
     */
    private static String clip(Throwable failure) {
        String message = failure.getMessage();
        if (message == null || message.isBlank()) {
            message = failure.getClass().getSimpleName();
        }
        message = message.replace('\r', ' ').replace('\n', ' ');
        return message.length() <= 300 ? message : message.substring(0, 300);
    }

    /**
     * A partial asks the loader for a file. This loader has no prefix, no suffix
     * and no read. {@code {{> secret}} } therefore cannot see {@code secret.hbs}.
     */
    private static final class RefusingLoader implements TemplateLoader {

        /** Refuses the read a partial would make, so nothing is loaded from classpath or disk. */
        @Override
        public TemplateSource sourceAt(String location) {
            throw new IllegalStateException("partials are not allowed");
        }

        /** Returns the name unchanged, because this loader never maps it to a file. */
        @Override
        public String resolve(String location) {
            return location;
        }

        /** Empty. A prefix would be a directory, and this loader has no files. */
        @Override
        public String getPrefix() {
            return "";
        }

        /** Empty, so a partial name cannot gain a suffix and become a file path. */
        @Override
        public String getSuffix() {
            return "";
        }

        /** Ignored. There is no directory for a prefix to point at. */
        @Override
        public void setPrefix(String prefix) {
        }

        /** Ignored. There is no file type for a suffix to add. */
        @Override
        public void setSuffix(String suffix) {
        }

        /** Ignored. Nothing is read, so a charset would change nothing. */
        @Override
        public void setCharset(Charset charset) {
        }

        /** Satisfies the interface. No template bytes are decoded. */
        @Override
        public Charset getCharset() {
            return StandardCharsets.UTF_8;
        }
    }
}
