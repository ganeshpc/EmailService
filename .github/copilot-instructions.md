# Copilot Instructions

## Project Context
This is a Java Spring Boot email notification service using Kafka for message queuing.

## Testing Guidelines
- Use JUnit 5 and AssertJ for assertions
- Use Mockito for mocking
- Use @SpringBootTest with @EmbeddedKafka for integration tests
- Use Awaitility for async assertions
- Follow Given-When-Then pattern in test names and structure
- Test both happy path and edge cases
- Clean up resources in @AfterEach methods