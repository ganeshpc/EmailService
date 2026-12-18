# Spring Boot internals in this service

Questions about the Boot 3.5 mechanisms this process actually uses: auto-configuration, property binding, Kafka factories, JDBC, Flyway, Actuator, and the security filter chain.

## Bootstrapping and auto-configuration

**Q1. Which Spring Boot generation is this, and what does the application class turn off?** [basic]

A: The parent is `spring-boot-starter-parent` 3.5.16, Java 21. Boot 4 exists. This service stays on 3.x. `@SpringBootApplication(exclude = UserDetailsServiceAutoConfiguration.class)` stops the generated local user, because the API is a bearer token or a gateway identity, not a form login. `@EnableConfigurationProperties` registers the eleven settings types. *See `pom.xml`, `EmailServiceApplication.java`.*

**Q2. Which starters are on the classpath, and which common ones are absent?** [intermediate]

A: Present: the core starter, JSON, JDBC, web, security, OAuth2 resource server, actuator, and `spring-kafka`. Absent: Spring Data JPA, Spring Cloud, and `spring-boot-starter-mail`. SMTP is Simple Java Mail. Resilience4j is three plain artifacts, not the Spring Cloud starter, so the Kafka pause stays in `ProtectedSend`. The AWS SDK is pinned at 2.31.50 because Boot does not manage it. *See `pom.xml`, `ProtectedSend.java`.*

**Q3. What does JDBC auto-configuration give this app that it never declares?** [intermediate]

A: `spring-boot-starter-jdbc` auto-configures a pooled `DataSource` (HikariCP, Boot's default) from `spring.datasource.url`, `username`, and `password`, plus a `JdbcTemplate` and a `DataSourceTransactionManager`. There is no `DataSource` `@Bean` in this repo. `TemplateRepository.register` is the method that uses `@Transactional`. The send path uses `JdbcTemplate` without wrapping the SMTP call in a transaction. *See `pom.xml`, `TemplateRepository.java`, `application.yml`.*

**Q4. How does Flyway run here?** [basic]

A: `spring.flyway.enabled` is true, and `flyway-core` plus `flyway-database-postgresql` are dependencies. Boot runs migrations from `classpath:db/migration` at startup before the app serves traffic. The scripts are `V1__create_send_status.sql`, `V2__send_status_updated_at_idx.sql`, `V3__create_templates.sql`, and `V4__add_send_status_message_id.sql`. A checksum change after a database has migrated fails startup. *See `application.yml`, `pom.xml`, `src/main/resources/db/migration/`.*

**Q5. What is the `EnvironmentPostProcessor` registered for, and when does it run?** [advanced]

A: `META-INF/spring/org.springframework.boot.env.EnvironmentPostProcessor` names `MskIamEnvironmentPostProcessor`. Boot calls it while the environment is being built, before beans exist, so Kafka auto-configuration sees the properties. It adds a first `MapPropertySource` named `msk-iam` only when the `msk-iam` profile is active or `email-service.kafka.auth` is `msk-iam`. *See `MskIamEnvironmentPostProcessor.java`, `src/main/resources/META-INF/spring/org.springframework.boot.env.EnvironmentPostProcessor`.*

**Q6. Why must that processor add `spring.kafka.properties.*` and not a custom bean later?** [advanced]

A: Consumers, producers, and the admin client the lag probe builds from `KafkaProperties.buildAdminProperties` all read `spring.kafka.properties`. Setting SASL on one factory and not the others would let the lag probe speak plaintext to MSK. The four keys are `security.protocol=SASL_SSL`, `sasl.mechanism=AWS_MSK_IAM`, the JAAS line with no password, and `sasl.client.callback.handler.class` for `IAMClientCallbackHandler`. *See `MskIamEnvironmentPostProcessor.java`, `TopicLagProbe.java`, `docs/configuration.md`.*

**Q7. What happens if someone also sets SCRAM through `SPRING_KAFKA_PROPERTIES_*`?** [intermediate]

A: The IAM post-processor, when enabled, inserts its source first and overwrites `security.protocol`. `docs/configuration.md` says not to set `EMAILSERVICE_KAFKA_AUTH` at the same time as the SCRAM variables. There is no SCRAM profile in this repo. SCRAM is three Kafka client properties supplied by the operator. *See `docs/configuration.md`, `MskIamEnvironmentPostProcessor.java`.*

## Configuration properties

**Q8. How does `email-service.smtp.from-address` become an environment variable?** [intermediate]

A: Boot relaxed binding upper-cases, turns dots into underscores, and removes dashes: `EMAILSERVICE_SMTP_FROMADDRESS`. The older form `EMAIL_SERVICE_SMTP_FROMADDRESS` also binds. `ProductionEnvironmentBindingTest` locks the names in `docs/configuration.md`. `EmailServiceProperties` is a `@ConfigurationProperties("email-service")` type with nested `topics`, `limits`, and `smtp`. *See `docs/configuration.md`, `EmailServiceProperties.java`.*

**Q9. Why are some settings separate `@ConfigurationProperties` classes?** [intermediate]

A: `AttachmentSettings`, `RetrySettings`, `CapacitySettings`, `ProtectionSettings`, `FairnessSettings`, `SecuritySettings`, `ApiSettings`, `RetentionSettings`, `TemplateSettings`, and `ObservabilitySettings` each own one prefix under `email-service` and validate in their setters or a startup method. `CapacityPlan.from` rejects `instances` outside 1 to 4. `SecuritySettings` rejects a `gateway-iam` secret shorter than 32 characters. *See `EmailServiceApplication.java`, `CapacityPlan.java`, `SecuritySettings.java`.*

**Q10. What does the `local` profile override, and why must it stay off in production?** [basic]

A: `application-local.yml` points Kafka at `localhost:9092`, Postgres at `localhost:5432` with user and password `emailservice`, SMTP at Mailpit on port 1025, LocalStack at `http://localhost:4566` with keys `test`/`test`, a dev HMAC secret, audience `email-service`, trace sampling 1.0, and `alert-window` 15s. It also clears the logstash console format. That HMAC key must not be deployed. *See `application-local.yml`.*

**Q11. Why do attachment keys without an endpoint fail startup?** [intermediate]

A: `AttachmentSettings.requireCoherent`, called from `AttachmentConfig`, rejects static access keys unless `email-service.attachments.endpoint` is set, and rejects an endpoint without keys. Production leaves endpoint, access key, and secret key empty so the SDK default chain uses the ECS task role. The client is built without contacting AWS. The first download resolves credentials. *See `AttachmentConfig.java`, `application.yml`.*

**Q12. How is a `Duration` property bound?** [basic]

A: Fields such as `email-service.protection.permit-timeout` (1s), `open-wait` (30s), `fairness.window` (1m), and `retention.period` (30d) are `java.time.Duration`. Boot parses the ISO-8601-like suffix. `KafkaConsumerConfig` injects `spring.kafka.listener.shutdown-timeout` with `@Value` and a default of `45s`, then stores milliseconds on the container. *See `application.yml`, `KafkaConsumerConfig.java`.*

## Kafka listener containers

**Q13. Why does this app define its own listener container factories?** [advanced]

A: Boot's Kafka auto-configuration builds one factory from `spring.kafka.listener.*`. This service needs three: the default `kafkaListenerContainerFactory` for normal, `highKafkaListenerContainerFactory`, and `retryKafkaListenerContainerFactory`. A factory the application builds does not inherit Boot's listener settings, so the code copies `auto-startup`, `observation-enabled`, and `shutdown-timeout` itself. *See `KafkaConsumerConfig.java`, `application.yml`.*

**Q14. What does `ack-mode: manual_immediate` mean on these factories?** [advanced]

A: `ContainerProperties.AckMode.MANUAL_IMMEDIATE` commits inside `Acknowledgment.acknowledge()`, on the listener thread, and `setSyncCommits(true)` waits for that commit. The yaml sets `spring.kafka.listener.ack-mode` and `enable-auto-commit: false`, but the custom factories must set the ack mode again or they would not follow the yaml. The processor is the only caller of `acknowledge`. *See `KafkaConsumerConfig.java`, `NormalPriorityListener.java`.*

**Q15. What does the common error handler do when the processor throws?** [intermediate]

A: `DefaultErrorHandler` with `FixedBackOff(1000, UNLIMITED_ATTEMPTS)`, `setAckAfterHandle(false)`, and `setCommitRecovered(false)` seeks back and does not commit. That path is for database and Kafka failures. Classified email failures are handled inside `EmailEventProcessor`, which then acknowledges. A classified failure that was also thrown would be retried forever and would never reach the dead-letter topic. *See `KafkaConsumerConfig.java`, `EmailEventProcessor.java`.*

**Q16. How do `@KafkaListener` group ids stay out of the annotation string?** [intermediate]

A: `groupId = "#{@consumerGroupNames.normal()}"` (and `high()` / `retry()`) is a SpEL bean reference. The ids are `email-normal`, `email-high`, and `email-retry`, with `idIsGroup = false`, so the id is the container id `ProtectedSend` pauses and not the Kafka group. Topics use property placeholders such as `${email-service.topics.normal}`. The normal listener uses the default factory name, so it does not set `containerFactory`. *See `NormalPriorityListener.java`, `HighPriorityListener.java`, `RetryListener.java`.*

**Q17. How does listener observation continue a trace?** [intermediate]

A: `spring.kafka.listener.observation-enabled` and `spring.kafka.template.observation-enabled` are true. `KafkaConsumerConfig.observe` copies the flag and the `ObservationRegistry` onto each factory. The container reads `traceparent` and opens the consumer span. Child spans `email.render`, `email.s3`, and `email.smtp` are created with `Observation.createNotStarted` in the processor and in `ProtectedSend`. The SMTP observation name is `smtp.call` so it does not steal the `email.smtp` timer. *See `KafkaConsumerConfig.java`, `ProtectedSend.java`, `EmailMetrics.java`.*

## Web, security, actuator, and scheduling

**Q18. What does `spring.mvc.problemdetails.enabled` change?** [basic]

A: Boot turns on its `ProblemDetail` responses for the exceptions it handles. The README describes those bodies as RFC 7807 problem documents. `server.error.include-message`, `include-stacktrace`, and `include-binding-errors` are `never`, so a framework error does not leak a stack. The status and template controllers also write `application/problem+json` themselves through `ProblemResponses` for 400, 401, 404, and 429. *See `application.yml`, `ProblemResponses.java`, `README.md`.*

**Q19. Why are there three `SecurityFilterChain` beans?** [advanced]

A: `apiSecurity` is created when `email-service.security.mode` is `jwt` or missing. `gatewayIamSecurity` is created only when the mode is `gateway-iam`. Both are stateless, disable CSRF, permit `/actuator/health` and `/actuator/health/**`, deny `/actuator/prometheus`, and authenticate everything else. `metricsPortSecurity` has `@Order(0)` and matches `request.getLocalPort() == metrics-port`, so it runs first and only on 8081. *See `ApiSecurityConfig.java`.*

**Q20. Why is the JWT decoder lazy when an issuer URI is set?** [advanced]

A: `NimbusJwtDecoder.withIssuerLocation` would fetch OIDC metadata while the bean is created. An identity-provider blip would fail the deploy, and ECS would restart and fetch again. The bean returns a `SupplierJwtDecoder` that builds the Nimbus decoder on the first request. A JWK-set URI is built immediately, but still requires `issuer-uri` so `iss` is checked. `gateway-iam` does not create this bean. *See `ApiSecurityConfig.java`.*

**Q21. What does the dev HMAC decoder deliberately skip?** [intermediate]

A: When no issuer and no JWK set are set, and `email-service.security.dev-hmac-secret` is at least 32 bytes, the decoder is `NimbusJwtDecoder.withSecretKey` using `MacAlgorithm.HS256` over the UTF-8 bytes. Validators are the defaults (expiry and not-before) plus `JwtAudienceValidator`. There is no issuer check. Audience is still required. The `local` profile sets both the secret and `email-service.security.audience=email-service`. *See `ApiSecurityConfig.java`, `application-local.yml`.*

**Q22. How does a verified JWT become the service name?** [intermediate]

A: `jwtAuthenticationConverter` reads `email-service.security.service-name-claim` (default `service_name`). A missing or blank claim throws `OAuth2AuthenticationException` (`invalid_token`), which the entry point turns into 401 with a `WWW-Authenticate: Bearer` header. A present claim becomes `JwtAuthenticationToken` whose name is that string, with an empty authority list. Ownership is a query filter, not a role. *See `ApiSecurityConfig.java`, `SecuritySettings.java`.*

**Q23. What does Actuator expose, and what do the health probes settings do?** [intermediate]

A: `management.endpoints.web.exposure.include` is `health,prometheus`. `endpoint.health.show-details` is `never`. `probes.enabled` is false, so Boot does not add the separate liveness and readiness groups. The ECS health check and the ALB both call `GET /actuator/health` and expect the process to stay UP when the SMTP breaker is open. There is no `HealthIndicator` for the breaker. *See `application.yml`, `ProtectedSend.java`, `infra/terraform/ecs.tf`.*

**Q24. How does the second Tomcat connector get created?** [intermediate]

A: `MetricsPortConfig` registers a `WebServerFactoryCustomizer<TomcatServletWebServerFactory>` that adds a `Connector` on `email-service.observability.metrics-port` (8081). The security chain for that local port permits only `/actuator/prometheus`. Prometheus in Compose scrapes `host.docker.internal:8081`. The API load balancer does not route to 8081. *See `MetricsPortConfig.java`, `ApiSecurityConfig.java`, `README.md`.*

**Q25. How do traces get from Micrometer to Jaeger?** [intermediate]

A: `micrometer-tracing-bridge-otel` and `opentelemetry-exporter-otlp` are on the classpath. `management.otlp.tracing.endpoint` defaults to `http://localhost:4318/v1/traces`. Sampling is `management.tracing.sampling.probability` (0.1, or 1.0 in the `local` profile). `TraceSampling` adds an `ObservationPredicate` that drops observations whose path starts with `/actuator` and whose name starts with `task ` or `tasks.scheduled`. *See `pom.xml`, `application.yml`, `TraceSampling.java`.*

**Q26. Why is the CloudWatch registry off by default?** [intermediate]

A: `management.cloudwatch.metrics.export.enabled` is false until the task role can call `cloudwatch:PutMetricData`. The namespace default is `email-service`. Micrometer appends `.value` to gauges and `.count` to counters, so the alarms read `email.circuit.breaker.open.value`, `email.dlt.count`, and `email.send.failure.rate.value`. The ECS task sets the export flag true. Local Prometheus does not need it. *See `application.yml`, `docs/deployment.md`, `pom.xml`.*

**Q27. How does structured logging get turned on without a logstash encoder dependency?** [basic]

A: `logging.structured.format.console` is `logstash`, which is Boot's built-in formatter. Each line is a JSON object with `@timestamp`, `message`, `logger_name`, `level`, MDC, and key-value pairs from `log.atInfo().addKeyValue`. The `local` profile sets the format empty and uses a pattern that prints `%mdc` and `%kvp`. No extra encoder library is on the classpath. *See `application.yml`, `application-local.yml`, `README.md`.*

**Q28. How is MDC kept off the next record?** [intermediate]

A: `EventMdc.put` sets `eventId`, `sourceService`, `correlationId`, and `templateId` on the listener thread. `EmailEventProcessor.process` and `RetryListener.onRetry` clear it in `finally`, including when the method throws. The container reuses the thread. A missing clear would stamp the next event with the previous ids. SLF4J's MDC is thread-local. *See `EventMdc.java`, `EmailEventProcessor.java`.*

**Q29. Which scheduler style does the expiry job use, and why not a fixed `@Scheduled` cron?** [intermediate]

A: `StatusExpiryJob` is a `SchedulingConfigurer` with `@EnableScheduling`. `configureTasks` registers an `IntervalTask` whose interval and initial delay are both `email-service.retention.run-delay` (1h), so tests can call `deleteExpired` and set the delay long enough that the schedule does not fire. `TopicLagProbe.sample` and the alert flush use `@Scheduled` instead. *See `StatusExpiryJob.java`, `TopicLagProbe.java`.*

**Q30. What does `server.shutdown=graceful` do that the Kafka timeout does not?** [intermediate]

A: It stops accepting new HTTP requests and waits for the ones in flight, inside `spring.lifecycle.timeout-per-shutdown-phase` (50s). The Kafka `shutdown-timeout` (45s) is only the listener containers. Both sit under the ECS `stopTimeout` of 60s. A status poll that outlives the phase is aborted. An email still inside SMTP is the listener's wait, not the web server's. *See `application.yml`, `docs/configuration.md`.*

**Q31. How does Boot bind `email-service.security.iam-callers` from one environment variable?** [advanced]

A: The documented variable is `EMAILSERVICE_SECURITY_IAMCALLERS`, a comma-separated list of `roleArn=serviceName`. `IamCallerDirectory.compile` splits those entries, ignores an IAM path on the role ARN, and fails startup on an empty list, a bad ARN, a service name that is not a lowercase slug of at most 64 characters, or two services for the same account and role name. In `jwt` mode the directory is empty and the list is not required. *See `SecuritySettings.java`, `IamCallerDirectory.java`, `docs/configuration.md`.*

**Q32. What fails startup on purpose when JWT mode has no keys?** [intermediate]

A: `jwtDecoder` throws `IllegalStateException` telling the operator to set `spring.security.oauth2.resourceserver.jwt.issuer-uri` or `jwk-set-uri`, plus `email-service.security.audience`. An unsigned token is therefore never accepted by the default yaml. The `local` profile is what makes a laptop start. Production `gateway-iam` skips the decoder entirely. *See `ApiSecurityConfig.java`, `application.yml`, `README.md`.*
