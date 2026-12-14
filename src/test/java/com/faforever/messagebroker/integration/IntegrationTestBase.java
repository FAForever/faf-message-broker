package com.faforever.messagebroker.integration;

import com.faforever.messagebroker.domain.LobbyCommandSchema;
import com.faforever.messagebroker.integration.RabbitMQTestClient.Received;
import com.faforever.messagebroker.message.LobbyCommandSchemaRepository;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.websockets.next.BasicWebSocketConnector;
import io.smallrye.jwt.build.Jwt;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

/// Shared setup for the `@QuarkusTest` integration tests, which run the whole application in the test JVM with the
/// `test,devservices` profiles. The injected [RabbitMQTestClient] records every message on the lobby and client
/// exchanges and is cleared before each test. Each test opens WebSocket clients with [#connect()] in a try-with-resources block. Connection settings for the
/// Dev Services containers and the JWT signing key come from the application config.
///
/// Tagged `integration` (inherited by the test classes), so `./gradlew test -PskipIntegrationTests` can leave them out.
@Tag(IntegrationTestBase.TAG)
abstract class IntegrationTestBase {

    static final String TAG = "integration";

    static final String CLIENT_IP = "10.20.30.40";

    static final String PLAYER_SESSION_UPDATE = "player.session.update";
    static final Duration NO_MESSAGE_WAIT = Duration.ofMillis(500);

    @TestHTTPResource("/")
    @SuppressWarnings("NullAway.Init")
    URI endpoint;

    /// Dependent bean: every `get()` is a new connector, so each client has its own handlers
    @Inject
    Instance<BasicWebSocketConnector> connectors;

    @Inject
    RabbitMQTestClient rabbit;

    @Inject
    LobbyCommandSchemaRepository lobbyCommandSchemaRepository;

    @Inject JsonMapper jsonMapper;

    /// Registers an inbound schema the way a backend service does and waits until the broker has stored it in the
    /// database. The broker applies a schema right after storing it.
    String registerInboundSchema(String route) {
        String command = "test_" + UUID.randomUUID().toString().replace("-", "");
        rabbit.publishToLobby("schema.update.test", """
                {
                  "command": "%s",
                  "direction": "inbound",
                  "route": "%s",
                  "schema": {
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "type": "object",
                    "properties": {
                      "command": {"const": "%s"},
                      "value": {"type": "string"}
                    },
                    "required": ["command", "value"]
                  }
                }""".formatted(command, route, command));
        await().atMost(RabbitMQTestClient.TIMEOUT)
               .until(() -> storedSchema(command, LobbyCommandSchema.Direction.INBOUND).isPresent());
        return command;
    }

    Optional<LobbyCommandSchema> storedSchema(String command, LobbyCommandSchema.Direction direction) {
        return lobbyCommandSchemaRepository.loadAll()
                                           .stream()
                                           .filter(schema -> schema.getId()
                                                                   .equals(new LobbyCommandSchema.Id(command,
                                                                                                     direction)))
                                           .findFirst();
    }

    @BeforeEach
    void clearReceivedMessages() {
        rabbit.clear();
    }

    /// Opens a new client. The caller owns it and closes it, usually with try-with-resources.
    LobbyTestClient connect() {
        return LobbyTestClient.connect(connectors.get(), endpoint, CLIENT_IP);
    }

    static String accessToken(int playerId, Set<String> scopes) {
        return Jwt.subject(String.valueOf(playerId)).claim("scp", List.copyOf(scopes)).sign();
    }

    /// Asks for a session, authenticates with a valid token and waits until the broker has published the new session,
    /// at which point the session is registered and reachable from RabbitMQ. Returns the session id.
    long authenticate(LobbyTestClient client, int playerId) throws Exception {
        client.send("""
                    {"command": "ask_session", "request_id": "session-request", "user_agent": "integration-test", "version": "1.0"}""");
        JsonNode sessionResponse = jsonMapper.readTree(client.receive());
        assertEquals("session", sessionResponse.get("command").stringValue());
        long sessionId = sessionResponse.get("session").longValue();

        client.send("""
                    {"command": "auth", "request_id": "auth-request", "token": "%s", "unique_id": "uid"}"""
                            .formatted(accessToken(playerId, Set.of("openid", "lobby"))));
        awaitPlayerSessionUpdate(sessionId, "new");
        return sessionId;
    }

    /// Waits until a player session update for the session in the given state has been published.
    void awaitPlayerSessionUpdate(long sessionId, String state) throws InterruptedException {
        rabbit.lobbyMessages().next(PLAYER_SESSION_UPDATE, candidate -> {
            JsonNode update = json(candidate);
            return update.path("session_id").longValue() == sessionId &&
                   state.equals(update.path("state").path("@type").stringValue());
        });
    }

    JsonNode json(Received received) {
        return jsonMapper.readTree(received.body());
    }
}
