# Email Notification Service

A production-grade email notification service built with Java, Spring Boot, and Apache Kafka. This service allows you to submit email requests via REST API, which are then processed asynchronously through Kafka and sent via email.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Email Producer │────▶│      Kafka      │────▶│ Email Consumer  │
│    Service      │     │    (Topic:      │     │    Service      │
│  (REST API)     │     │ email-notification-events) │  (Sends Email)  │
└─────────────────┘     └─────────────────┘     └─────────────────┘
        │                                               │
        │                                               ▼
        │                                       ┌─────────────────┐
        │                                       │  File-based     │
        │                                       │  Email Server   │
        │                                       │  (for dev/test) │
        │                                       └─────────────────┘
        ▼
   POST /api/v1/emails
   POST /api/v1/emails/batch
```

## Features

- **REST API** for submitting email requests (single and batch)
- **Swagger/OpenAPI UI** for interactive API documentation and testing
- **Kafka Integration** for reliable message queuing
- **Async Processing** with manual acknowledgment
- **Retry Mechanism** with configurable backoff
- **Dead Letter Queue (DLQ)** for failed messages
- **File-based Email Server** for development/testing (writes emails to files)
- **Pluggable Email Sender** - easily swap with real SMTP server
- **Health Checks & Metrics** via Spring Boot Actuator
- **Structured Logging** with SLF4J
- **Input Validation** with Bean Validation
- **Comprehensive Test Suite** with 159+ tests across all modules

## Prerequisites

- Java 17 or higher
- Maven 3.8+
- Linux/MacOS (scripts provided are bash-based)
- `nc` (netcat) command for port checking

## Project Structure

```
EmailService/
├── email-producer/          # REST API service for submitting emails
├── email-consumer/          # Service that consumes from Kafka and sends emails
├── shared/                  # Shared models and utilities
├── kafka-setup/             # Kafka setup scripts
│   └── scripts/
│       ├── start-kafka.sh   # Download and start Kafka
│       └── stop-kafka.sh    # Stop Kafka
├── pom.xml                  # Parent Maven POM
└── README.md               # This file
```

## Quick Start

### 1. Start Kafka

Run the provided script to download and start Kafka locally:

```bash
./kafka-setup/scripts/start-kafka.sh
```

This script will:
- Download Apache Kafka 3.6.1 (if not already present)
- Start Zookeeper on port 2181
- Start Kafka on port 9092
- Create the required topics:
  - `email-notification-events` (3 partitions)
  - `email-notification-events-dlq` (1 partition)

To stop Kafka:

```bash
./kafka-setup/scripts/stop-kafka.sh
```

### 2. Build the Project

```bash
mvn clean install
```

### 3. Start the Email Consumer Service

In a new terminal:

```bash
cd email-consumer
mvn spring-boot:run
```

Or build and run the JAR:

```bash
cd email-consumer
mvn clean package
java -jar target/email-consumer-1.0.0-SNAPSHOT.jar
```

The consumer service will:
- Start on port 8081
- Connect to Kafka
- Listen for email events
- Write received emails to `./emails-output/` directory

### 4. Start the Email Producer Service

In another new terminal:

```bash
cd email-producer
mvn spring-boot:run
```

Or build and run the JAR:

```bash
cd email-producer
mvn clean package
java -jar target/email-producer-1.0.0-SNAPSHOT.jar
```

The producer service will:
- Start on port 8080
- Expose REST API endpoints
- Publish email events to Kafka
- Serve Swagger UI at http://localhost:8080/swagger-ui.html

### 5. Access Swagger UI (Interactive API Documentation)

Once the producer service is running, open your browser and navigate to:

```
http://localhost:8080/swagger-ui.html
```

The Swagger UI provides:
- Interactive documentation of all API endpoints
- Ability to test endpoints directly from the browser
- Request/response schemas with examples
- Input validation information

**Available Endpoints in Swagger UI:**
- `POST /api/v1/emails` - Send a single email
- `POST /api/v1/emails/batch` - Send batch emails (max 100)
- `GET /api/v1/emails/health` - Health check

### 6. Send a Test Email

Use curl to send a test email:

```bash
curl -X POST http://localhost:8080/api/v1/emails \
  -H "Content-Type: application/json" \
  -d '{
    "from": "sender@example.com",
    "to": "recipient@example.com",
    "subject": "Test Email",
    "body": "This is a test email from the notification service!",
    "priority": "NORMAL"
  }'
```

Expected response:
```json
{
  "success": true,
  "message": "Email request accepted for processing",
  "data": {
    "eventId": "uuid-here",
    "status": "ACCEPTED",
    "acceptedAt": "2024-01-01T12:00:00Z"
  },
  "timestamp": "2024-01-01T12:00:00Z"
}
```

### 6. Check the Output

The consumer service will:
1. Log the file path in the console:
   ```
   ========================================
   EMAIL WRITTEN TO FILE: /path/to/EmailService/emails-output/email_20240101_120000_xxxx_Test_Email.txt
   ========================================
   ```
2. Create the file in `./emails-output/` directory with the full email content

## API Documentation

### Swagger/OpenAPI Documentation

The Email Producer Service provides interactive API documentation via Swagger UI:

- **Swagger UI**: http://localhost:8080/swagger-ui.html
- **OpenAPI JSON**: http://localhost:8080/v3/api-docs
- **OpenAPI YAML**: http://localhost:8080/v3/api-docs.yaml

### Send Single Email

**Endpoint:** `POST /api/v1/emails`

**Request Body:**
```json
{
  "from": "sender@example.com",
  "to": "recipient@example.com",
  "cc": "cc@example.com",
  "bcc": "bcc@example.com",
  "subject": "Email Subject",
  "body": "Email body content",
  "bodyType": "TEXT",
  "priority": "NORMAL",
  "templateId": "welcome-template",
  "templateData": {
    "name": "John",
    "company": "Acme Inc"
  }
}
```

**Required Fields:**
- `from` - Sender email address
- `to` - Recipient email address
- `subject` - Email subject
- `body` - Email body

**Optional Fields:**
- `cc` - CC recipients
- `bcc` - BCC recipients
- `bodyType` - TEXT or HTML (default: TEXT)
- `priority` - HIGH, NORMAL, or LOW (default: NORMAL)
- `templateId` - Template identifier
- `templateData` - Key-value pairs for template variables
- `attachments` - Map of attachment names to file paths
- `scheduledTime` - ISO 8601 timestamp for scheduled sending

### Send Batch Emails

**Endpoint:** `POST /api/v1/emails/batch`

**Request Body:**
```json
{
  "emails": [
    {
      "from": "sender@example.com",
      "to": "user1@example.com",
      "subject": "Email 1",
      "body": "Body 1"
    },
    {
      "from": "sender@example.com",
      "to": "user2@example.com",
      "subject": "Email 2",
      "body": "Body 2"
    }
  ]
}
```

**Limitations:**
- Maximum 100 emails per batch

### Health Check

**Endpoint:** `GET /api/v1/emails/health`

**Response:**
```json
{
  "success": true,
  "message": "Email Producer Service is running",
  "timestamp": "2024-01-01T12:00:00Z"
}
```

## Configuration

### Producer Service (application.yml)

```yaml
server:
  port: 8080

spring:
  kafka:
    bootstrap-servers: localhost:9092

kafka:
  topic:
    email-notification-events: email-notification-events
```

### Consumer Service (application.yml)

```yaml
server:
  port: 8081

spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: email-consumer-group

kafka:
  topic:
    email-notification-events: email-notification-events
    dlq: email-notification-events-dlq

# Email configuration
email:
  sender:
    type: file  # Options: file, smtp
  file:
    output-dir: ./emails-output
```

## Replacing the File-based Email Server

To use a real email server (e.g., SMTP), implement the `EmailSender` interface:

```java
@Service
@ConditionalOnProperty(name = "email.sender.type", havingValue = "smtp")
public class SmtpEmailSender implements EmailSender {
    
    @Override
    public void sendEmail(EmailEvent emailEvent) throws Exception {
        // Your SMTP implementation here
    }
}
```

Then update the configuration:

```yaml
email:
  sender:
    type: smtp
```

## Monitoring

Both services expose Actuator endpoints:

- Health: `http://localhost:8080/actuator/health` (producer) or `http://localhost:8081/actuator/health` (consumer)
- Metrics: `http://localhost:8080/actuator/metrics` or `http://localhost:8081/actuator/metrics`
- Prometheus: `http://localhost:8080/actuator/prometheus` or `http://localhost:8081/actuator/prometheus`

## Troubleshooting

### Kafka Connection Issues

1. Ensure Kafka is running:
   ```bash
   nc -z localhost 9092
   ```

2. Check Kafka logs:
   ```bash
   tail -f kafka-setup/logs/kafka.log
   ```

### Port Already in Use

If ports 8080 or 8081 are already in use, modify the `server.port` in the respective `application.yml` files.

### Email Files Not Created

1. Check the consumer service logs for errors
2. Verify the output directory exists and is writable:
   ```bash
   ls -la emails-output/
   ```

## Development

### Building

```bash
mvn clean install
```

### Running Tests

Run all tests across all modules:

```bash
mvn test
```

Run tests for a specific module:

```bash
# Producer tests only
mvn test -pl email-producer

# Consumer tests only
mvn test -pl email-consumer

# Shared module tests
mvn test -pl shared
```

Run a specific test class:

```bash
mvn test -pl email-producer -Dtest=EmailControllerTest
```

### Test Summary

The project includes comprehensive test coverage across all modules:

| Module | Test Classes | Test Count | Coverage Areas |
|--------|-------------|------------|----------------|
| **email-producer** | 5 classes | 119 tests | Unit, Integration, Validation, Web Layer, Full-Suite |
| **email-consumer** | 3 classes | 20 tests | Unit, Integration, Listener |
| **email-producer (Full-Suite)** | 1 class | 20 tests | End-to-end, Load, Edge Cases |
| **Total** | **9 classes** | **159+ tests** | |

**Test Categories:**
- **Unit Tests**: Service layer logic, validation rules
- **Web Layer Tests**: Controller endpoints with MockMvc
- **Integration Tests**: Embedded Kafka, full request/response flow
- **Validation Tests**: Bean validation, error handling
- **End-to-End Tests**: Producer → Kafka → Consumer flow
- **Load Tests**: Concurrent requests, batch processing
- **Edge Case Tests**: Unicode, large payloads, empty fields

### Code Style

The project follows standard Java conventions with:
- 4-space indentation
- Proper Javadoc comments
- SLF4J for logging
- Bean Validation for input validation

## License

This project is provided as-is for educational and development purposes.
