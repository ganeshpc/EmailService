package com.company.emailservice.template;

/**
 * The version the registry just inserted.
 *
 * <p>The server picked {@code version}. The caller does not send one. The first
 * version of an id is 1. The next is one higher than the highest row stored.
 *
 * @param templateId the id from the path
 * @param version the new version number
 * @param owningService the service that owns the id, which is the caller
 */
public record RegisteredVersion(String templateId, int version, String owningService) {
}
