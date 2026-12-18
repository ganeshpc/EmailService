# Production configuration

ECS injects these as environment variables. Spring Boot maps a property to a variable by upper-casing it, turning each dot into an underscore, and removing dashes. `email-service.smtp.from-address` becomes `EMAILSERVICE_SMTP_FROMADDRESS`. `ProductionEnvironmentBindingTest` checks every name in the table against that mapping.

Spring also accepts the older spelling where a dash becomes an underscore (`EMAIL_SERVICE_SMTP_FROMADDRESS`). The names below are the ones the test locks.

Do not activate the `local` profile in production. It installs a dev HMAC key.

| Property | Environment variable | Default | Production |
| --- | --- | --- | --- |
| `spring.kafka.bootstrap-servers` | `SPRING_KAFKA_BOOTSTRAPSERVERS` | `localhost:9092` | Required. The MSK bootstrap brokers. |
| `email-service.kafka.auth` | `EMAILSERVICE_KAFKA_AUTH` | empty (plaintext) | Set `msk-iam` for IAM auth. Leave empty for plaintext. |
| `spring.kafka.listener.shutdown-timeout` | `SPRING_KAFKA_LISTENER_SHUTDOWNTIMEOUT` | `45s` | Optional. How long a listener may finish the current email and commit. |
| `spring.datasource.url` | `SPRING_DATASOURCE_URL` | local Postgres URL | Required. RDS JDBC URL. |
| `spring.datasource.username` | `SPRING_DATASOURCE_USERNAME` | `emailservice` | Required. |
| `spring.datasource.password` | `SPRING_DATASOURCE_PASSWORD` | `emailservice` | Required. From Secrets Manager. |
| `email-service.smtp.host` | `EMAILSERVICE_SMTP_HOST` | `localhost` | Required. Company mail server. |
| `email-service.smtp.port` | `EMAILSERVICE_SMTP_PORT` | `1025` | Required. `587` for STARTTLS, `465` for SMTPS. |
| `email-service.smtp.transport` | `EMAILSERVICE_SMTP_TRANSPORT` | `SMTP` | Required. `SMTP_TLS` or `SMTPS`. |
| `email-service.smtp.username` | `EMAILSERVICE_SMTP_USERNAME` | empty | Required when the server authenticates. |
| `email-service.smtp.password` | `EMAILSERVICE_SMTP_PASSWORD` | empty | Required with the username. From Secrets Manager. Not logged. |
| `email-service.smtp.from-address` | `EMAILSERVICE_SMTP_FROMADDRESS` | `notification@companyname.com` | Set the real company address. |
| `email-service.smtp.message-id-domain` | `EMAILSERVICE_SMTP_MESSAGEIDDOMAIN` | domain of `from-address` | Optional hostname in the generated Message-ID (`<uuid@domain>`). Empty uses the domain of the from address. A value that is not a hostname fails startup. |
| `email-service.capacity.instances` | `EMAILSERVICE_CAPACITY_INSTANCES` | `4` | Required to match the ECS task count (3 or 4). The rate and SMTP pool are `total / instances`. |
| `email-service.topics.normal` | `EMAILSERVICE_TOPICS_NORMAL` | `email.events.normal` | Set only if the platform named it differently. |
| `email-service.topics.high` | `EMAILSERVICE_TOPICS_HIGH` | `email.events.high` | Same. |
| `email-service.topics.retry-30s` | `EMAILSERVICE_TOPICS_RETRY30S` | `email.retry.30s` | Same. |
| `email-service.topics.retry-5m` | `EMAILSERVICE_TOPICS_RETRY5M` | `email.retry.5m` | Same. |
| `email-service.topics.retry-1h` | `EMAILSERVICE_TOPICS_RETRY1H` | `email.retry.1h` | Same. |
| `email-service.topics.dlt` | `EMAILSERVICE_TOPICS_DLT` | `email.dlt` | Same. |
| `email-service.consumer-group-prefix` | `EMAILSERVICE_CONSUMERGROUPPREFIX` | `email-service` | Set when the task role allows a different prefix. Groups are `{prefix}-normal`, `{prefix}-high`, `{prefix}-retry`. |
| `email-service.protection.listener-concurrency` | `EMAILSERVICE_PROTECTION_LISTENERCONCURRENCY` | `1` | Optional. Threads on the normal topic. At or below its partition count. |
| `email-service.protection.high-listener-concurrency` | `EMAILSERVICE_PROTECTION_HIGHLISTENERCONCURRENCY` | `1` | Optional. Threads on the high topic. |
| `email-service.attachments.bucket` | `EMAILSERVICE_ATTACHMENTS_BUCKET` | `email-attachments` | Required to be the real bucket. |
| `email-service.attachments.region` | `EMAILSERVICE_ATTACHMENTS_REGION` | `us-east-1` | Required to match the bucket. Leave endpoint and keys empty so the task role is used. |
| `email-service.observability.alert-topic-arn` | `EMAILSERVICE_OBSERVABILITY_ALERTTOPICARN` | empty | Required if alerts should publish. Empty disables them. |
| `email-service.observability.alert-region` | `EMAILSERVICE_OBSERVABILITY_ALERTREGION` | `us-east-1` | Set when the topic is in another region. |
| `email-service.observability.metrics-port` | `EMAILSERVICE_OBSERVABILITY_METRICSPORT` | `8081` | Optional. Prometheus port. Not on the API load balancer. |
| `email-service.security.mode` | `EMAILSERVICE_SECURITY_MODE` | `jwt` | Production sets `gateway-iam`. `jwt` is the local profile and the tests. |
| `email-service.security.gateway-secret` | `EMAILSERVICE_SECURITY_GATEWAYSECRET` | empty | Required in `gateway-iam`. At least 32 characters. ECS injects it from Secrets Manager. It is not a plain environment value in the task definition, and it is never logged. |
| `email-service.security.iam-callers` | `EMAILSERVICE_SECURITY_IAMCALLERS` | empty | Required in `gateway-iam`. Comma-separated `roleArn=serviceName` entries. A path on the role ARN is ignored when matching the assumed-role ARN. |
| `spring.security.oauth2.resourceserver.jwt.issuer-uri` | `SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUERURI` | empty | `jwt` mode only. Not set in production. `gateway-iam` does not decode a JWT and does not contact an identity provider. |
| `email-service.security.audience` | `EMAILSERVICE_SECURITY_AUDIENCE` | empty | `jwt` mode only. Expected `aud`. The local profile sets `email-service`. |
| `email-service.security.service-name-claim` | `EMAILSERVICE_SECURITY_SERVICENAMECLAIM` | `service_name` | `jwt` mode only. The claim that names the caller. |
| `management.cloudwatch.metrics.export.enabled` | `MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_ENABLED` | `false` | Set `true` when the task role can publish metrics. |
| `management.cloudwatch.metrics.export.namespace` | `MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_NAMESPACE` | `email-service` | Optional. |
| `management.otlp.tracing.endpoint` | `MANAGEMENT_OTLP_TRACING_ENDPOINT` | `http://localhost:4318/v1/traces` | Required if traces should leave the task. |
| `management.tracing.sampling.probability` | `MANAGEMENT_TRACING_SAMPLING_PROBABILITY` | `0.1` | Optional. |
| `email-service.retention.period` | `EMAILSERVICE_RETENTION_PERIOD` | `30d` | Optional. Status row age. |
| `server.shutdown` | `SERVER_SHUTDOWN` | `graceful` | Leave `graceful`. |
| `spring.lifecycle.timeout-per-shutdown-phase` | `SPRING_LIFECYCLE_TIMEOUTPERSHUTDOWNPHASE` | `50s` | Under the ECS stop timeout of 60s. |

## MSK with IAM

Decided Kafka authentication. The task role signs the connection. No Kafka password. Who creates the topics and grants publisher write is still open.

Either:

```text
EMAILSERVICE_KAFKA_AUTH=msk-iam
```

or add `msk-iam` to `SPRING_PROFILES_ACTIVE`. Do not combine that profile with `local`.

The process then sets these on the consumer, the producer, and the admin client the lag probe uses:

| Client property | Value |
| --- | --- |
| `security.protocol` | `SASL_SSL` |
| `sasl.mechanism` | `AWS_MSK_IAM` |
| `sasl.jaas.config` | `software.amazon.msk.auth.iam.IAMLoginModule required;` |
| `sasl.client.callback.handler.class` | `software.amazon.msk.auth.iam.IAMClientCallbackHandler` |

The handler comes from `aws-msk-iam-auth` on the classpath. The JAAS line has no password.

## SASL/SCRAM

The other design option. This service has no SCRAM profile. Put the password in the environment from Secrets Manager and set the client properties directly:

```text
SPRING_KAFKA_PROPERTIES_SECURITY_PROTOCOL=SASL_SSL
SPRING_KAFKA_PROPERTIES_SASL_MECHANISM=SCRAM-SHA-512
SPRING_KAFKA_PROPERTIES_SASL_JAAS_CONFIG=org.apache.kafka.common.security.scram.ScramLoginModule required username="THE_USER" password="THE_PASSWORD";
```

Those three names use underscores because the Kafka property keys already contain dots (`security.protocol`), and a dot in a property becomes an underscore in the variable. Do not set `EMAILSERVICE_KAFKA_AUTH` at the same time. The IAM post-processor would overwrite the protocol.

## SMTP TLS

`SMTP_TLS` is STARTTLS (usually port 587). `SMTPS` is TLS from the first byte (usually port 465). Both set `ssl.checkserveridentity=true`. The session does not set `ssl.trust=*`. The startup log records host, port, transport and whether auth is on. It does not record the password.

## Shutdown

On SIGTERM the listeners stop polling and wait up to `spring.kafka.listener.shutdown-timeout` (45s) for the email in flight to finish, update the status row, and commit the offset. The web server then shuts down gracefully. Both waits sit inside `spring.lifecycle.timeout-per-shutdown-phase` (50s), which is inside the ECS stop timeout of 60s.

The image exposes `8080` (API and health) and `8081` (Prometheus). `curl` is installed for the ECS health check. The JVM uses `-XX:MaxRAMPercentage=75.0` and `-XX:+ExitOnOutOfMemoryError`.
