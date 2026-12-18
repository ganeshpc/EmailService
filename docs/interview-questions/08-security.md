# Security and IAM

Questions about how callers are authenticated, how ownership is enforced, and how the AWS roles are scoped.

## Modes and the filter chain

**Q1. What are the two security modes, and which one starts by default?** [basic]

A: `email-service.security.mode` is `jwt` or `gateway-iam`. The default is `jwt`. Production sets `gateway-iam`. `jwt` with no issuer, no JWK set, and no dev HMAC secret refuses to start, so an unsigned token is not accepted by accident. `gateway-iam` does not decode a JWT and does not contact an identity provider. *See `SecuritySettings.java`, `ApiSecurityConfig.java`, `application.yml`.*

**Q2. Why is CSRF disabled and the session stateless?** [intermediate]

A: Both chains call `csrf(AbstractHttpConfigurer::disable)` and `SessionCreationPolicy.STATELESS`. Callers are services with a bearer token or SigV4, not browsers posting cookies. A session would add a credential this API does not use. Health stays anonymous so the load balancer can call it with no headers. *See `ApiSecurityConfig.java`.*

**Q3. What is open, what is denied, and what requires authentication on port 8080?** [basic]

A: `/actuator/health` and `/actuator/health/**` are `permitAll`. `/actuator/prometheus` is `denyAll` on this chain, so a token still gets 403 and a missing token gets 401. Every other path, including the status and template routes, requires an authentication. The metrics port is a different chain. *See `ApiSecurityConfig.java`, `README.md`.*

**Q4. Why is Prometheus not anonymous on the API port?** [intermediate]

A: The internal load balancer and API Gateway forward every path on 8080. An anonymous scrape endpoint there would publish counters and the failure-rate gauge to anyone who can invoke the API. Port 8081 permits only `/actuator/prometheus`. In production the task security group does not accept 8081 unless `prometheus_scraper_cidr_blocks` is set, and it defaults to empty. Alarms use CloudWatch instead. *See `ApiSecurityConfig.java`, `docs/deployment.md`.*

**Q5. What does `UserDetailsServiceAutoConfiguration` being excluded prevent?** [basic]

A: Boot would otherwise create a user with a generated password and log it. The API would then have a second way in. Excluding that auto-configuration leaves the resource server, or the gateway filter, as the only authentication. *See `EmailServiceApplication.java`.*

## JWT mode

**Q6. What checks does a production JWT get?** [intermediate]

A: Signature via the issuer's keys or a `jwk-set-uri`, expiry and not-before from `JwtValidators.createDefaultWithValidators`, `iss` via `JwtIssuerValidator` against `spring.security.oauth2.resourceserver.jwt.issuer-uri`, and `aud` via `JwtAudienceValidator` against `email-service.security.audience`. A key set alone is rejected at startup because it does not prove `iss`. A missing audience fails startup too. *See `ApiSecurityConfig.java`.*

**Q7. Why is issuer discovery deferred?** [advanced]

A: Building the decoder with `withIssuerLocation` during context refresh would call the identity provider at deploy time. A blip would fail the task, and ECS would restart and call again. `SupplierJwtDecoder` builds the Nimbus decoder on the first request. A down provider fails that request. The process stays up. `gateway-iam` never takes this path. *See `ApiSecurityConfig.java`.*

**Q8. What is special about the local HMAC tokens?** [intermediate]

A: `email-service.security.dev-hmac-secret` must be at least 32 bytes. The decoder uses `MacAlgorithm.HS256` on those UTF-8 bytes. Audience is required (`email-service` in the `local` profile). Issuer is not checked. `scripts/mint-token` signs a one-hour token with that key and puts the service in the `service_name` claim. `--audience other-api` mints a token this service rejects. Do not deploy the dev key. *See `ApiSecurityConfig.java`, `application-local.yml`, `scripts/mint-token`.*

**Q9. Why is a valid signature with no `service_name` still a 401?** [intermediate]

A: The signature proves the issuer wrote the token. It does not name the caller. `serviceAuthentication` reads `email-service.security.service-name-claim` (default `service_name`) and throws `invalid_token` when the claim is missing or blank. The entry point answers 401 with `WWW-Authenticate: Bearer`. Ownership checks never see that request. *See `ApiSecurityConfig.java`.*

**Q10. What does the service do with authorities on a JWT?** [basic]

A: `new JwtAuthenticationToken(jwt, List.of(), service)` sets the name to the service and passes an empty authority list. There are no roles such as `TEMPLATE_ADMIN`. Authorization is "this name matches `source_service` or `owning_service`." A mismatch is 404 with the same body as a missing row, not 403. *See `ApiSecurityConfig.java`, `StatusController.java`, `TemplateController.java`.*

## Gateway IAM

**Q11. What does API Gateway check before this process sees the request?** [intermediate]

A: The HTTP API uses AWS IAM (SigV4) on every route. The caller signs with its own role. The gateway allows the call only when that role may `execute-api:Invoke` on this API. The integration then writes `x-email-caller-arn` from `$context.identity.userArn` and `x-email-gateway-secret`. Kafka does not pass through the gateway. *See `docs/deployment.md`, `infra/terraform/apigateway.tf`, `docs/concepts.md`.*

**Q12. Why is the gateway secret required if the ARN header is already there?** [advanced]

A: The AWS mapping docs do not say that `overwrite` removes a header the client sent itself. A caller who reached the load balancer without the gateway could invent `x-email-caller-arn`. The secret is compared in constant time (`SHA-256` digests and `MessageDigest.isEqual`). Missing, wrong, or duplicated headers are 401 with the body `Authentication is required.`, which does not say which check failed. *See `GatewayIamFilter.java`, `docs/concepts.md`.*

**Q13. Which ARNs are accepted, and which are 401 versus 403?** [advanced]

A: `IamCallerDirectory.parseCaller` accepts one assumed-role ARN (`arn:aws:sts::ACCOUNT:assumed-role/ROLE/session`) or one IAM role ARN. It rejects a blank header, a comma joining two ARNs, an IAM user, and the account root. Those are 401. A role that parses but is not in the map is 403, `The caller is not allowed to do that.` The match key is the 12-digit account plus the role name. A path on the configured ARN is ignored, because an assumed-role ARN has no path. *See `IamCallerDirectory.java`, `GatewayIamFilter.java`.*

**Q14. How is the caller list injected, and what does startup reject?** [intermediate]

A: `EMAILSERVICE_SECURITY_IAMCALLERS` is a comma-separated list of `roleArn=serviceName`, built from Terraform `api_callers`. `gateway-iam` requires at least one entry, a lowercase slug service name of at most 64 characters, a real role ARN, and no two services for the same account and role name. The secret must be at least 32 characters. It is injected from Secrets Manager as `EMAILSERVICE_SECURITY_GATEWAYSECRET`, not as a plain task-definition environment value. *See `SecuritySettings.java`, `docs/deployment.md`, `docs/configuration.md`.*

**Q15. What does `Authorization` do in `gateway-iam`?** [basic]

A: Nothing. The filter never reads it. A bearer token is not a credential in this mode, and the 401 entry point does not send `WWW-Authenticate: Bearer`. `scripts/call-api-as-gateway` sends the two gateway headers. `scripts/mint-token` is the `jwt` path. *See `GatewayIamFilter.java`, `README.md`.*

**Q16. Why can a publisher in another AWS account not call this HTTP API directly?** [advanced]

A: HTTP APIs do not support resource policies. A cross-account call needs both an identity policy and a resource policy, and the second one cannot be attached here. The documented path is a role in this account, `api_invoke_policy_arn` attached to it, a trust to the other account, and `sts:AssumeRole`. `api_callers` must list that role in this account. The module does not create the trust. *See `docs/deployment.md`, `infra/terraform/outputs.tf`.*

## Ownership and abuse

**Q17. How does a caller fail to read another service's status?** [intermediate]

A: `SendStatusRepository.findVisible` filters `event_id` and `source_service` in one query. A miss is 404 `No status for that event.`, whether the id is unknown or owned by someone else. The failures list is the caller's name only. There is no admin override. The poll limiter key is that same name. *See `SendStatusRepository.java`, `StatusController.java`.*

**Q18. Why is template registration 409 while a read of someone else's template is 404?** [intermediate]

A: The first registration claims the id. A different service needs to know the id is taken so it can pick another, but the 409 body does not name the owner. GET and preview by a non-owner use the same 404 as a missing version (`No template for that id and version.`), so they do not reveal that the id exists. *See `TemplateController.java`, `TemplateRepository.java`, `README.md`.*

**Q19. What stops one publisher from attaching another publisher's S3 object?** [advanced]

A: Not the task role. That role can read the whole attachments bucket. `AttachmentStore.allowedKey` requires the key to start with `<sourceService>/` and rejects empty, `.`, and `..` segments. A wrong bucket is also permanent, before any network call. Terraform can additionally grant each publisher `s3:PutObject` only under its own prefix via `attachment_publishers`. An empty map means those grants live in the publishers' stacks. *See `AttachmentStore.java`, `docs/deployment.md`, `infra/terraform/s3.tf`.*

**Q20. What HTML attacks does the sanitizer target?** [intermediate]

A: `HtmlBodySanitizer` uses the OWASP policy of formatting, blocks, links, and tables. Script tags and their text are removed. Event-handler attributes such as `onclick` are removed and the element stays. `javascript:` URLs are not on the link allow-list. Template values are HTML-escaped by default, and the sanitizer still runs after triple braces. This is not a substitute for publishers sending the right content. *See `HtmlBodySanitizer.java`, `docs/concepts.md`.*

**Q21. What header injection is blocked on attachments and subjects?** [intermediate]

A: `AttachmentNames` drops characters below `0x20`, DEL, quotes, backslashes, slashes, semicolons, and Unicode line separators from the file name, and caps it at 200 characters. Content types that are not a single token `type/subtype` become `application/octet-stream`. A rendered subject that contains a line break is rejected so it cannot start a second mail header. *See `AttachmentNames.java`, `TemplateRenderer.java`.*

**Q22. What is logged, and what must never be logged?** [basic]

A: State lines carry `eventId`, `sourceService`, `correlationId`, `templateId`, and on failure a masked reason and the SMTP code. The body, the rendered output, the template data, the recipient list, attachment bytes, the SMTP password, and the gateway secret are not logged. `EmailAddressMasker` reduces an address to `g***@example.com`. A debug line on the gateway path logs the service and the caller ARN. *See `EventMdc.java`, `EmailAddressMasker.java`, `GatewayIamFilter.java`.*

**Q23. How is the status API stopped from being polled without bound?** [intermediate]

A: `PollRateLimiter` gives each calling service 10 permits per second (`email-service.api.permits-per-period` and `limit-refresh`). Unused permits are not saved. The HTTP thread does not wait. The response is 429 with `Retry-After` set to the refresh period, at least 1 second. Template routes are not on this limiter. A second service has its own bucket. *See `PollRateLimiter.java`, `application.yml`.*

## IAM roles and secrets

**Q24. What may the task role do, and what may it not do?** [intermediate]

A: Read the attachments bucket, publish to the alarm topic, and `cloudwatch:PutMetricData` only in the app metrics namespace. When `enable_msk_iam_auth` is true it may connect to MSK, use consumer groups under the prefix, describe those groups and topics, read end offsets, and `kafka-cluster:WriteDataIdempotently` plus the transactional-id access MSK requires for an idempotent producer. No access keys are created. Publisher roles are not created here. *See `docs/deployment.md`, `infra/terraform/iam.tf`.*

**Q25. How is the execution role different from the task role?** [basic]

A: The execution role is ECS itself: pull the image, write logs, and read the mail password and the database password. The task role is the Java process. The application does not use the execution role's credentials. Putting S3 read on the execution role would not help `S3Client`, and putting the database password on the task role as a plain environment value is what the module avoids. *See `docs/deployment.md`, `infra/terraform/ecs.tf`.*

**Q26. Where do the two passwords come from at runtime?** [intermediate]

A: `EMAILSERVICE_SMTP_PASSWORD` comes from the Secrets Manager secret Terraform creates empty. Terraform never stores the mail password. `SPRING_DATASOURCE_PASSWORD` comes from the RDS-managed master secret. Both are injected when the task starts. A later rotation does not change a running container's environment. *See `docs/deployment.md`, `infra/terraform/secrets.tf`, `infra/terraform/rds.tf`.*

**Q27. What does the S3 bucket policy refuse besides a missing IAM grant?** [intermediate]

A: Public access is blocked, objects are encrypted, and the bucket policy denies requests that are not HTTPS (`aws:SecureTransport`). Objects expire after 30 days. Incomplete multipart uploads are aborted after 7 days. The application does not expire objects itself. *See `infra/terraform/s3.tf`, `README.md`.*

**Q28. Why does the load balancer security group matter as much as the secret?** [advanced]

A: TLS ends at API Gateway. The hop to the internal load balancer is HTTP in the private subnets. The load balancer security group accepts only the VPC link, on port 80. The task security group accepts the load balancer only on 8080. A request that skips the gateway cannot present the secret, and it also cannot open a socket to the task. Health checks call the task from the load balancer and do not go through the gateway. *See `docs/deployment.md`, `infra/terraform/networking.tf`.*

**Q29. What would go wrong if actuator env or heap dump were exposed?** [intermediate]

A: The proxy forwards every path to a caller who may `execute-api:Invoke`. `env` would show the datasource password and the gateway secret that ECS injected. A heap dump could contain the same values and email bodies. The deployment note says not to enable those endpoints. Exposure is only `health` and `prometheus`, and prometheus is denied on 8080. *See `application.yml`, `docs/deployment.md`.*

**Q30. How are Kafka ACLs expected to enforce priority?** [intermediate]

A: This service does not check which publisher may use `email.events.high`. The platform is supposed to grant `WRITE` on that topic only to the services that send OTPs and password resets, and `WRITE` on `email.events.normal` to the others. This service's group prefix needs `READ` on both main topics and the retry topics, and `WRITE` on the retry topics and `email.dlt`. Who creates those grants is still an open item. *See `README.md`, `docs/design.md`.*

**Q31. What does the image do to shrink the credential surface?** [basic]

A: Multi-stage build, JRE not JDK in the runtime stage, `curl` and `ca-certificates` only, a non-root user `appuser` with uid 10001, and no AWS keys in the image. S3 and SNS clients use the default credential chain unless a LocalStack endpoint is set. Those dummy keys are rejected unless the endpoint is set. *See `Dockerfile`, `AttachmentConfig.java`, `application.yml`.*

**Q32. What is the Chatbot guardrail protecting?** [intermediate]

A: When `enable_chatbot_teams` is true, the channel would otherwise get `AdministratorAccess`, which is the provider default. `variables.tf` sets the guardrail to `CloudWatchReadOnlyAccess` so the Teams channel can show an alarm and cannot change the account. The Java process never talks to Chatbot. It only publishes to SNS. *See `infra/terraform/chatbot.tf`, `infra/terraform/variables.tf`, `docs/deployment.md`.*
