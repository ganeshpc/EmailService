package com.company.emailservice.config;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Maps an IAM role to the publishing service that owns it.
 *
 * <p>API Gateway puts the caller's STS assumed-role ARN on the request. That
 * ARN has no IAM path: {@code assumed-role/order-service-role/session} is the
 * same role as {@code role/team/order-service-role}. Matching uses the account
 * and the role name only. The path in a configured ARN is ignored.
 *
 * <p>Only roles are accepted. An IAM user, the account root, or a header that
 * joins two ARNs with a comma is not a role and is left unmatched.
 */
public final class IamCallerDirectory {

    /** Publisher names, same slug and length as {@code source_service}. */
    private static final Pattern SERVICE_NAME = Pattern.compile("[a-z0-9]+(?:-[a-z0-9]+)*");

    private static final int MAX_SERVICE_NAME = 64;

    /** A role name segment. AWS allows these characters and at most 64 of them. */
    private static final String ROLE_CHARS = "[A-Za-z0-9+=,.@_-]{1,64}";

    private static final Pattern IAM_ROLE = Pattern.compile(
            "^arn:(aws|aws-cn|aws-us-gov):iam::(\\d{12}):role/(" + ROLE_CHARS + "(?:/" + ROLE_CHARS + ")*)$");

    private static final Pattern ASSUMED_ROLE = Pattern.compile(
            "^arn:(aws|aws-cn|aws-us-gov):sts::(\\d{12}):assumed-role/(" + ROLE_CHARS + ")/([^/\\s,]{1,64})$");

    private final Map<RoleKey, String> serviceByRole;

    private IamCallerDirectory(Map<RoleKey, String> serviceByRole) {
        this.serviceByRole = serviceByRole;
    }

    /** No roles. Used while {@code jwt} mode is on and the caller list is not read. */
    public static IamCallerDirectory empty() {
        return new IamCallerDirectory(Map.of());
    }

    /**
     * Builds the map from {@code roleArn=serviceName} entries. Fails startup
     * when the list is empty, an entry is not that shape, a role ARN or a
     * service name is not valid, or one account-and-role-name maps to two services.
     *
     * @param entries configured callers, already split
     * @return the directory
     */
    public static IamCallerDirectory compile(List<String> entries) {
        if (entries == null || entries.isEmpty()) {
            throw new IllegalStateException(
                    "email-service.security.iam-callers must list at least one role");
        }
        Map<RoleKey, String> map = new LinkedHashMap<>();
        for (String raw : entries) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalStateException(
                        "email-service.security.iam-callers must list at least one role");
            }
            int split = raw.lastIndexOf('=');
            if (split <= 0 || split == raw.length() - 1) {
                throw new IllegalStateException(
                        "email-service.security.iam-callers entries must be roleArn=serviceName");
            }
            String arn = raw.substring(0, split).trim();
            String service = raw.substring(split + 1).trim();
            if (service.length() > MAX_SERVICE_NAME || !SERVICE_NAME.matcher(service).matches()) {
                throw new IllegalStateException(
                        "email-service.security.iam-callers service name must be a lowercase slug"
                                + " of at most " + MAX_SERVICE_NAME + " characters");
            }
            RoleKey key = roleKey(arn);
            if (key == null) {
                throw new IllegalStateException(
                        "email-service.security.iam-callers value is not an IAM role ARN");
            }
            String previous = map.putIfAbsent(key, service);
            if (previous != null) {
                throw new IllegalStateException(
                        "email-service.security.iam-callers maps account " + key.account()
                                + " role " + key.roleName() + " to more than one service");
            }
        }
        return new IamCallerDirectory(Map.copyOf(map));
    }

    /**
     * The service name for a caller header, or null when the header is missing,
     * not a single role ARN, or not in this directory.
     *
     * <p>Null covers two different answers the filter turns into different HTTP
     * statuses: {@link #parseCaller} null means the header is not a role (401),
     * and a parsed role missing from the map means the role is known but not
     * allowed (403). Callers check {@link #parseCaller} first.
     *
     * @param account 12-digit account
     * @param roleName role name, path already removed
     * @return the publishing service, or null
     */
    public String serviceFor(String account, String roleName) {
        return serviceByRole.get(new RoleKey(account, roleName));
    }

    /**
     * Reads one caller ARN. An assumed-role ARN and a role ARN both work.
     * Anything else, including a comma joining two ARNs, returns null.
     *
     * @param header the {@code x-email-caller-arn} value, or null
     * @return account and role name, or null when this is not one role
     */
    public static RoleKey parseCaller(String header) {
        if (header == null || header.isBlank() || header.indexOf(',') >= 0) {
            return null;
        }
        String value = header.trim();
        Matcher assumed = ASSUMED_ROLE.matcher(value);
        if (assumed.matches()) {
            return new RoleKey(assumed.group(2), assumed.group(3));
        }
        return roleKey(value);
    }

    /**
     * Account and role name from an IAM role ARN, or null when it is not one.
     * The last path segment is the role name.
     */
    private static RoleKey roleKey(String arn) {
        Matcher matcher = IAM_ROLE.matcher(arn);
        if (!matcher.matches()) {
            return null;
        }
        String pathAndName = matcher.group(3);
        int slash = pathAndName.lastIndexOf('/');
        String roleName = slash < 0 ? pathAndName : pathAndName.substring(slash + 1);
        return new RoleKey(matcher.group(2), roleName);
    }

    /**
     * Account plus role name. The path is not part of the key.
     *
     * @param account 12-digit AWS account
     * @param roleName role name without its path
     */
    public record RoleKey(String account, String roleName) {
    }
}
