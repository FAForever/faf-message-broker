# AGENTS.md

Guidance for AI coding agents working in this repository. For the full architecture, protocol and configuration
reference, read [README.md](README.md). This file covers what you need to change code safely.

## What this is

`faf-message-broker` is a Quarkus 4 / Java 25 service that sits between FAF clients (WebSocket) and backend services
(RabbitMQ). It authenticates clients with Hydra JWTs, validates every inbound message against a JSON Schema stored in
PostgreSQL, publishes the message to RabbitMQ, and routes outbound messages back to sessions or players.

## Commands

Use the Gradle wrapper (`./gradlew` on POSIX, `.\gradlew.bat` on Windows).

| Task                          | Command                                                             |
|:------------------------------|:--------------------------------------------------------------------|
| Compile (runs Error Prone and NullAway) | `./gradlew compileJava compileTestJava`                   |
| Run all tests                 | `./gradlew test`                                                    |
| Run one test class            | `./gradlew test --tests 'com.faforever.messagebroker.message.MessageBrokerTest'` |
| Full build (what CI runs)     | `./gradlew build`                                                   |
| Dev mode                      | `./gradlew quarkusDev` (needs Postgres, RabbitMQ and Hydra, usually from the FAForever gitops-stack Tilt setup) |

Tests are component tests that need no external services, so `./gradlew test` is the standard way to check a change.
CI (`.github/workflows/build.yaml`) runs `./gradlew build` on JDK 25 (Temurin) for every push, PR and merge-queue run.

## Layout

All code is in `src/main/java/com/faforever/messagebroker/`:

- `endpoint/websocket/`: the WebSocket endpoint (`LobbyWebSocket`), connection wrapper and newline-terminated JSON codec.
- `session/`: per-connection state. `SessionHandler` (one per connection, `@Dependent`) handles the handshake, auth,
  ping and the inbound and outbound queues. `SessionExecutorProducer` produces the bounded single-threaded virtual-thread
  executors it uses.
- `message/`: `MessageBroker` (RabbitMQ in and out, session and player registry, routing), schema registry and
  repository, JSON conversion.
  - `message/client/`: messages exchanged with WebSocket clients (`ProtocolMessage`, `ConnectionMessage`, ...).
  - `message/service/`: messages exchanged with backend services over RabbitMQ.
- `interceptor/message/`: SmallRye outgoing interceptors that set RabbitMQ metadata (persistence, reply-to, routing).
- `interceptor/cdi/`: the MDC logging interceptor (`@MDCPopulated`).
- `domain/`: JPA entities (`LobbyCommandSchema`).
- `policy/`: REST client for the optional policy server.
- `config/FAFProperties.java`: the typed `faf.*` config mapping.
- `src/main/resources/application.yml`: all runtime config, RabbitMQ channel definitions and `%dev`/`%test` profiles.
- `src/main/resources/db/migration/`: Flyway migrations (`V<n>__description.sql`).

Tests are in `src/test/java/com/faforever/messagebroker/`. Session tests are in the `endpoint.session` test package,
not `session`, so they import the classes under test.

## Code conventions

- **Null safety is a compile error.** NullAway runs in JSpecify mode and `module-info.java` is `@NullMarked`, so
  everything is non-null by default. Mark nullable fields, parameters and returns with `org.jspecify.annotations.Nullable`
  (for nested types: `LongTaskTimer.@Nullable Sample`). Every new test package needs a `package-info.java` with
  `@NullMarked`, matching the existing ones.
- **JPMS module.** The app is a named module. If you add a dependency whose packages you use, add the matching
  `requires` to `src/main/java/module-info.java` or compilation fails.
- **Dependencies** go in `gradle/libs.versions.toml`, then `build.gradle.kts`. Leave out the version for anything the
  Quarkus BOM manages. Renovate handles version bumps.
- **Modern Java 25.** Use records, sealed types, pattern matching, unnamed variables (`_`) and virtual threads
  (`@RunOnVirtualThread`, `Thread.ofVirtual()`). Write doc comments as Markdown `///` comments, not `/** */`.
- **Lombok.** Use `@Slf4j`. `lombok.config` renames the logger field to `LOG`, so log with `LOG.info(...)`.
- **CDI.** Prefer constructor injection and `final` fields. Use qualifiers and `@Produces` methods instead of injecting
  factories (see `SessionExecutorProducer` with `@Inbound` and `@Outbound`).
- **Jackson 3** (`tools.jackson.*` packages, not `com.fasterxml.jackson.databind`). The wire format is snake_case.
- **Configuration.** Add new `faf.*` settings to `FAFProperties` with a `@WithDefault`, wire an environment variable in
  `application.yml`, and document it in the README configuration table. Infrastructure values that are not part of the
  typed mapping go under `reference.faf.*`.
- **Metrics.** Meter names use the `faf.` prefix (for example `faf.messages.dropped` with a `direction` tag).

## Testing conventions

- Use `@QuarkusComponentTest` with `@InjectMock` for collaborators and `@TestConfigProperty` for config. Don't use
  `@QuarkusTest`, because it would need the real infrastructure.
- Use JUnit 5, Mockito, Hamcrest and JSONAssert. The Mockito inline agent is attached by `build.gradle.kts`.
- Concurrency code (session executors and queues) must be tested deterministically: control execution with latches,
  semaphores or substituted executors.
- Serialization changes must keep `MessageSerializationTest` passing. It pins the client wire format.

## Things to keep in sync

- **RabbitMQ channels:** `application.yml` is the source of truth for exchanges, queues and routing keys. The README's
  channel table can lag behind it, so check the YAML before relying on the README, and update the README when you
  change channels.
- **Protocol or behaviour changes:** update the relevant README section (handshake, `failed_message`, queuing, session
  tracking) in the same change.
- **Database:** never edit an existing Flyway migration. Add a new `V<n+1>__*.sql` file.

## Git

- Work on a branch, not `main`. Commit messages are short imperative sentences (for example "Simplify SessionHandler").
- Before committing, run `./gradlew build` and make sure it passes. It includes static analysis.
