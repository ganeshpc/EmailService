package com.company.emailservice.config;

import com.company.emailservice.api.ProblemResponses;
import com.company.emailservice.config.IamCallerDirectory.RoleKey;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Turns the two headers API Gateway adds into the calling service's name.
 *
 * <p>SigV4 at the gateway is what proves the caller has a role that may invoke
 * the API. This filter does not verify that signature. It trusts
 * {@code x-email-caller-arn} only when {@code x-email-gateway-secret} matches
 * the secret Terraform gave both the gateway and this task. The AWS mapping
 * docs do not say that {@code overwrite} removes a header the client sent, so
 * the secret is what a request that never passed through the gateway cannot
 * have. The load balancer is also reachable only from the VPC link.
 *
 * <p>A missing or wrong secret, a missing ARN, an IAM user, the account root,
 * a malformed ARN, or two ARNs joined by a comma are all 401 with the same
 * problem body. The body does not say which check failed. A role ARN we could
 * read but that is not in the caller list is 403: the caller is authenticated
 * and not allowed. {@code Authorization} is ignored. There is no JWT decode
 * on this path.
 *
 * <p>Health is not filtered. The load balancer calls it with no headers.
 */
public final class GatewayIamFilter extends OncePerRequestFilter {

    static final String SECRET_HEADER = "x-email-gateway-secret";

    static final String ARN_HEADER = "x-email-caller-arn";

    /** Same sentence for every 401, so the body does not say which check failed. */
    static final String UNAUTHORIZED = "Authentication is required.";

    private static final Logger log = LoggerFactory.getLogger(GatewayIamFilter.class);

    private final ObjectMapper objectMapper;
    private final byte[] expectedSecretDigest;
    private final IamCallerDirectory callers;

    /**
     * @param objectMapper writes the problem document
     * @param gatewaySecret the task's copy of the gateway secret; never logged
     * @param callers account and role name to service name
     */
    public GatewayIamFilter(ObjectMapper objectMapper, String gatewaySecret, IamCallerDirectory callers) {
        this.objectMapper = objectMapper;
        this.expectedSecretDigest = digest(gatewaySecret);
        this.callers = callers;
    }

    /**
     * Health stays anonymous. Every other path on this chain must present the
     * gateway secret and one role ARN.
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String path = request.getRequestURI();
        if (path != null && (path.equals("/actuator/health") || path.startsWith("/actuator/health/"))) {
            chain.doFilter(request, response);
            return;
        }
        if (!secretMatches(singleHeader(request, SECRET_HEADER))) {
            reject(request, response, HttpStatus.UNAUTHORIZED, UNAUTHORIZED);
            return;
        }
        String arn = singleHeader(request, ARN_HEADER);
        RoleKey role = IamCallerDirectory.parseCaller(arn);
        if (role == null) {
            reject(request, response, HttpStatus.UNAUTHORIZED, UNAUTHORIZED);
            return;
        }
        String service = callers.serviceFor(role.account(), role.roleName());
        if (service == null) {
            reject(request, response, HttpStatus.FORBIDDEN, "The caller is not allowed to do that.");
            return;
        }
        SecurityContextHolder.getContext().setAuthentication(new GatewayCaller(service));
        log.atDebug().setMessage("gateway caller").addKeyValue("service", service).addKeyValue("callerArn", arn).log();
        chain.doFilter(request, response);
    }

    /**
     * One header value, or null when the header is missing or was sent twice.
     * A comma inside the value is kept here; {@link IamCallerDirectory#parseCaller}
     * rejects it so two ARNs joined by a proxy are not one caller.
     */
    private static String singleHeader(HttpServletRequest request, String name) {
        List<String> values = Collections.list(request.getHeaders(name));
        if (values.size() != 1) {
            return null;
        }
        return values.get(0);
    }

    /**
     * Compares digests, not the raw strings, so the time does not depend on
     * which character differed or whether the header was missing. The secret
     * itself is not retained after construction, only its digest.
     */
    private boolean secretMatches(String provided) {
        byte[] given = digest(provided == null ? "" : provided);
        return MessageDigest.isEqual(expectedSecretDigest, given);
    }

    /** SHA-256 of the UTF-8 bytes. A missing header is hashed as an empty string. */
    private static byte[] digest(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (java.security.NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is required", ex);
        }
    }

    /** Writes a problem document and stops the chain. The secret is not included. */
    private void reject(HttpServletRequest request, HttpServletResponse response, HttpStatus status, String detail)
            throws IOException {
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        objectMapper.writeValue(response.getOutputStream(), ProblemResponses.body(request, status, detail));
    }

    /**
     * The authentication the controllers already read. {@link #getName()} is the
     * publishing service, which is what ownership and the poll limiter use.
     */
    static final class GatewayCaller extends AbstractAuthenticationToken {

        private final String serviceName;

        private GatewayCaller(String serviceName) {
            super(AuthorityUtils.NO_AUTHORITIES);
            this.serviceName = serviceName;
            setAuthenticated(true);
        }

        /** No credential is stored. The gateway secret must not sit on the context. */
        @Override
        public Object getCredentials() {
            return "";
        }

        @Override
        public Object getPrincipal() {
            return serviceName;
        }

        @Override
        public String getName() {
            return serviceName;
        }
    }
}
