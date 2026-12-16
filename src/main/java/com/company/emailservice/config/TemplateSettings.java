package com.company.emailservice.config;

import jakarta.annotation.PostConstruct;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Caps and the render cache for templates.
 *
 * <p>HTML size uses {@code email-service.limits.max-body-bytes} (500 KB). The
 * settings here are the ones that apply only to templates. A version never
 * changes, so the cache does not need a time-to-live. When it is full, the least
 * recently used version is dropped and the next render reads that version from
 * the database again.
 */
@ConfigurationProperties(prefix = "email-service.templates")
public class TemplateSettings {

    /**
     * How many template versions the render cache keeps. Default 500.
     * Unit: entries. Minimum 1.
     */
    private int cacheSize = 500;

    /**
     * Longest subject template, and the longest rendered subject, in characters.
     * Default 500. A line break is rejected separately so the subject cannot
     * start a second mail header.
     */
    private int maxSubjectChars = 500;

    /**
     * Longest plain-text body, in bytes, both as stored and as rendered.
     * Default 512000 (500 * 1024), the same cap as HTML.
     */
    private int maxTextBytes = 512_000;

    /**
     * Rejects a configuration that would make the cache or a cap meaningless.
     * Fails startup rather than failing the first registration.
     */
    @PostConstruct
    void check() {
        if (cacheSize < 1) {
            throw new IllegalStateException("email-service.templates.cache-size must be at least 1");
        }
        if (maxSubjectChars < 1) {
            throw new IllegalStateException("email-service.templates.max-subject-chars must be at least 1");
        }
        if (maxTextBytes < 1) {
            throw new IllegalStateException("email-service.templates.max-text-bytes must be at least 1");
        }
    }

    /** @return the render cache capacity, in versions */
    public int getCacheSize() {
        return cacheSize;
    }

    /** @param cacheSize capacity from configuration, in versions */
    public void setCacheSize(int cacheSize) {
        this.cacheSize = cacheSize;
    }

    /** @return the subject cap, in characters */
    public int getMaxSubjectChars() {
        return maxSubjectChars;
    }

    /** @param maxSubjectChars subject cap from configuration, in characters */
    public void setMaxSubjectChars(int maxSubjectChars) {
        this.maxSubjectChars = maxSubjectChars;
    }

    /** @return the plain-text cap, in bytes */
    public int getMaxTextBytes() {
        return maxTextBytes;
    }

    /** @param maxTextBytes plain-text cap from configuration, in bytes */
    public void setMaxTextBytes(int maxTextBytes) {
        this.maxTextBytes = maxTextBytes;
    }
}
