package com.company.emailservice.template;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * Stores template versions. Rows are inserted and then only read.
 *
 * <p>Template versioning: the first registration of an id inserts
 * {@code template_owner}. That primary key is the claim. A second service's
 * insert does nothing, the row lock shows the other owner, and the call fails.
 * The same service's next registration locks the owner row and inserts
 * {@code max(version) + 1}. Two callers therefore cannot take the same number,
 * and a number is never reused because this class has no update and no delete.
 *
 * <p>Immutability matters for mail already in the queue. An event names
 * {@code templateId} and {@code templateVersion}. Editing the wording is a new
 * version. The queued event keeps rendering the version it was published with.
 *
 * <p>{@link #register} is one database transaction. The owner insert and the
 * version insert commit together, so a failed registration does not leave an
 * id claimed with no version. {@link #databaseLoads} counts {@link #find} calls
 * so a test can show the render cache absorbed the second read.
 *
 * <p>See docs/concepts.md, "Template versioning and immutability".
 */
@Repository
public class TemplateRepository {

    private static final TypeReference<List<String>> NAMES = new TypeReference<>() {
    };

    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final AtomicLong loads = new AtomicLong();

    /**
     * @param jdbc the service database
     * @param objectMapper reads and writes the required-variable list as JSON
     */
    public TemplateRepository(JdbcTemplate jdbc, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
    }

    /**
     * Inserts the next version, or reports that another service owns the id.
     *
     * <p>The {@code FOR UPDATE} lock is held to the end of this transaction, so
     * a concurrent registration of the same id waits, then reads the new max.
     *
     * @param owningService the caller, who becomes the owner on the first insert
     * @param templateId slug that has already been validated
     * @param draft subject, bodies and required variables
     * @return the version that was inserted
     * @throws TemplateIdTakenException when a different service already owns the id
     */
    @Transactional
    public RegisteredVersion register(String owningService, String templateId, TemplateDraft draft) {
        jdbc.update(
                """
                INSERT INTO template_owner (template_id, owning_service, created_at)
                VALUES (?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT (template_id) DO NOTHING
                """,
                templateId, owningService);
        String owner = jdbc.queryForObject(
                "SELECT owning_service FROM template_owner WHERE template_id = ? FOR UPDATE",
                String.class,
                templateId);
        if (!owningService.equals(owner)) {
            throw new TemplateIdTakenException(templateId);
        }
        Integer max = jdbc.queryForObject(
                "SELECT COALESCE(MAX(version), 0) FROM template_version WHERE template_id = ?",
                Integer.class,
                templateId);
        int version = (max == null ? 0 : max) + 1;
        jdbc.update(
                """
                INSERT INTO template_version
                    (template_id, version, subject, body_html, body_text, required_variables, created_at)
                VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                """,
                templateId,
                version,
                draft.subject(),
                draft.bodyHtml(),
                draft.bodyText(),
                variables(draft.requiredVariables()));
        return new RegisteredVersion(templateId, version, owningService);
    }

    /**
     * One version, joined to its owner. A miss is empty. Misses are not cached
     * by the caller: the template may be registered a moment later.
     *
     * @param templateId template id
     * @param version version number
     * @return the row, or empty
     */
    public Optional<StoredTemplate> find(String templateId, int version) {
        loads.incrementAndGet();
        List<StoredTemplate> rows = jdbc.query(
                """
                SELECT v.template_id, v.version, o.owning_service, v.subject, v.body_html,
                       v.body_text, v.required_variables, v.created_at
                FROM template_version v
                JOIN template_owner o ON o.template_id = v.template_id
                WHERE v.template_id = ? AND v.version = ?
                """,
                this::map,
                templateId,
                version);
        return rows.stream().findFirst();
    }

    /**
     * How many times {@link #find} has read the database in this process.
     * The render cache is doing its job when a second render does not increase this.
     *
     * @return the number of {@link #find} calls since startup
     */
    public long databaseLoads() {
        return loads.get();
    }

    /** JSON for the variable column. A failure here is a bug, not a bad request. */
    private String variables(List<String> names) {
        try {
            return objectMapper.writeValueAsString(names);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("could not store required variables", ex);
        }
    }

    /** One stored version, including its owner and the declared variable names. */
    private StoredTemplate map(ResultSet rs, int row) throws SQLException {
        List<String> names;
        try {
            names = objectMapper.readValue(rs.getString("required_variables"), NAMES);
        } catch (JsonProcessingException ex) {
            throw new SQLException("required_variables is not a JSON list", ex);
        }
        return new StoredTemplate(
                rs.getString("template_id"),
                rs.getInt("version"),
                rs.getString("owning_service"),
                rs.getString("subject"),
                rs.getString("body_html"),
                rs.getString("body_text"),
                List.copyOf(names),
                rs.getObject("created_at", OffsetDateTime.class).toInstant());
    }
}
