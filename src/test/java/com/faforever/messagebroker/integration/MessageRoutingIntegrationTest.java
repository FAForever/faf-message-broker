package com.faforever.messagebroker.integration;

import com.faforever.messagebroker.domain.LobbyCommandSchema;
import com.faforever.messagebroker.message.LobbyCommandSchemaRepository;
import com.faforever.messagebroker.integration.RabbitMQTestClient.Received;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.skyscreamer.jsonassert.JSONAssert;
import org.skyscreamer.jsonassert.JSONCompareMode;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// Exercises the message paths between WebSocket clients and backend services over RabbitMQ: schema registration,
/// validated inbound publishing, outbound routing to sessions, players and everyone, and session state requests.
@QuarkusTest
@WithTestResource(JwtKeyTestResource.class)
class MessageRoutingIntegrationTest extends IntegrationTestBase {

    private static final Duration NO_MESSAGE_WAIT = Duration.ofMillis(500);

    @Inject
    MeterRegistry meterRegistry;

    @Inject
    LobbyCommandSchemaRepository lobbyCommandSchemaRepository;

    /// Registers an inbound schema the way a backend service does and waits until the broker has applied it.
    private String registerInboundSchema(String route) {
        String command = "test_" + UUID.randomUUID().toString().replace("-", "");
        double registrations = schemaRegistrations();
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
        await().atMost(RabbitMQTestClient.TIMEOUT).until(() -> schemaRegistrations() > registrations);
        return command;
    }

    /// The `faf.schema.registrations` counter is incremented once a registration has been stored and applied.
    private double schemaRegistrations() {
        return meterRegistry.find("faf.schema.registrations").counters().stream().mapToDouble(Counter::count).sum();
    }

    private Optional<LobbyCommandSchema> storedSchema(String command, LobbyCommandSchema.Direction direction) {
        return lobbyCommandSchemaRepository.loadAll()
                                           .stream()
                                           .filter(schema -> schema.getId()
                                                                   .equals(new LobbyCommandSchema.Id(command,
                                                                                                     direction)))
                                           .findFirst();
    }

    @Test
    void connectionMessageSchemasAreStoredAtStartup() {
        for (String command : new String[]{"ping", "pong", "ask_session", "auth"}) {
            assertTrue(storedSchema(command, LobbyCommandSchema.Direction.INBOUND).isPresent(),
                       () -> "inbound schema for " + command + " should be stored");
        }
        for (String command : new String[]{"ping", "pong", "session", "authentication_failed", "failed_message"}) {
            assertTrue(storedSchema(command, LobbyCommandSchema.Direction.OUTBOUND).isPresent(),
                       () -> "outbound schema for " + command + " should be stored");
        }
    }

    @Test
    void registeredSchemaIsStoredInDatabase() throws Exception {
        String command = registerInboundSchema("test");

        LobbyCommandSchema stored = storedSchema(command, LobbyCommandSchema.Direction.INBOUND).orElseThrow();
        assertEquals("test", stored.getRoute());
        assertEquals("string", stored.getSchema().path("properties").path("value").path("type").stringValue());
    }

    @Test
    void validLobbyMessageIsPublishedToSchemaRoute() throws Exception {
        String command = registerInboundSchema("game");

        try (LobbyTestClient client = connect()) {
            long sessionId = authenticate(client, 21);

            client.send("""
                        {"command": "%s", "request_id": "request-1", "value": "hello"}""".formatted(command));

            Received delivery = rabbit.inboundMessages().nextWithRoutingKey("inbound.faf.game." + command);
            JSONAssert.assertEquals("""
                                    {
                                      "session_id": %d,
                                      "player_id": 21,
                                      "message": {"command": "%s", "request_id": "request-1", "value": "hello"}
                                    }""".formatted(sessionId, command), delivery.body(), JSONCompareMode.NON_EXTENSIBLE);
            assertEquals("application/json", delivery.contentType());
            assertEquals(2, delivery.deliveryMode(), "inbound messages must be persistent");
        }
    }

    @Test
    void lobbyMessageWithoutRequestIdIsPublishedWithGeneratedRequestId() throws Exception {
        String command = registerInboundSchema("game");

        try (LobbyTestClient client = connect()) {
            authenticate(client, 22);

            client.send("""
                        {"command": "%s", "value": "hello"}""".formatted(command));

            String requestId = json(rabbit.inboundMessages().nextWithRoutingKey("inbound.faf.game." + command)).path("message").path("request_id").stringValue();
            assertTrue(requestId != null && !requestId.isBlank(), "request_id should have been generated");
        }
    }

    @Test
    void lobbyMessageFailingSchemaIsRejected() throws Exception {
        String command = registerInboundSchema("game");

        try (LobbyTestClient client = connect()) {
            authenticate(client, 23);

            client.send("""
                        {"command": "%s", "request_id": "request-1", "value": 42}""".formatted(command));

            JSONAssert.assertEquals("""
                                    {
                                      "command": "failed_message",
                                      "request_id": "request-1",
                                      "message": "Invalid message received",
                                      "message_key": "message.invalid"
                                    }""", client.receive(), JSONCompareMode.NON_EXTENSIBLE);
            rabbit.inboundMessages().assertNoMessage(NO_MESSAGE_WAIT);
        }
    }

    @Test
    void unknownLobbyCommandIsRejected() throws Exception {

        try (LobbyTestClient client = connect()) {
            authenticate(client, 24);

            client.send("""
                        {"command": "no_such_command", "request_id": "request-1"}""");

            JSONAssert.assertEquals("""
                                    {
                                      "command": "failed_message",
                                      "request_id": "request-1",
                                      "message": "Invalid message received",
                                      "message_key": "message.invalid"
                                    }""", client.receive(), JSONCompareMode.NON_EXTENSIBLE);
            rabbit.inboundMessages().assertNoMessage(NO_MESSAGE_WAIT);
        }
    }

    @Test
    void gameMessageIsPublishedToGpgRoute() throws Exception {

        try (LobbyTestClient client = connect()) {
            long sessionId = authenticate(client, 25);

            client.send("""
                        {"command": "GameState", "target": "game", "args": ["Idle"]}""");

            Received delivery = rabbit.inboundMessages().nextWithRoutingKey("inbound.gpg.GameState");
            JSONAssert.assertEquals("""
                                    {
                                      "session_id": %d,
                                      "player_id": 25,
                                      "message": {"command": "GameState", "target": "game", "args": ["Idle"]}
                                    }""".formatted(sessionId), delivery.body(), JSONCompareMode.NON_EXTENSIBLE);
            assertEquals(2, delivery.deliveryMode(), "inbound messages must be persistent");
        }
    }

    @Test
    void invalidGameMessageIsRejected() throws Exception {

        try (LobbyTestClient client = connect()) {
            authenticate(client, 26);

            client.send("""
                        {"command": "GameState", "target": "game", "args": ["Idle"], "extra": true}""");

            JSONAssert.assertEquals("""
                                    {
                                      "command": "failed_message",
                                      "request_id": "",
                                      "message": "Invalid message received",
                                      "message_key": "message.invalid"
                                    }""", client.receive(), JSONCompareMode.NON_EXTENSIBLE);
            rabbit.inboundMessages().assertNoMessage(NO_MESSAGE_WAIT);
        }
    }

    @Test
    void outboundMessageIsDeliveredToTargetSessionOnly() throws Exception {
        try (LobbyTestClient target = connect(); LobbyTestClient otherSessionOfSamePlayer = connect()) {
            long targetSessionId = authenticate(target, 31);
            authenticate(otherSessionOfSamePlayer, 31);

            rabbit.publishToClient("outbound.test", """
                    {
                      "target": {"@type": "session", "session_id": %d},
                      "message": {"command": "custom_notice", "request_id": "out-1", "text": "hi", "nested": {"a": [1, 2]}}
                    }""".formatted(targetSessionId));

            JSONAssert.assertEquals("""
                                    {"command": "custom_notice", "request_id": "out-1", "text": "hi", "nested": {"a": [1, 2]}}""",
                                    target.receive(), JSONCompareMode.NON_EXTENSIBLE);
            otherSessionOfSamePlayer.assertNoMessage(NO_MESSAGE_WAIT);
        }
    }

    @Test
    void outboundMessageIsDeliveredToAllSessionsOfTargetPlayer() throws Exception {
        try (LobbyTestClient first = connect(); LobbyTestClient second = connect();
             LobbyTestClient otherPlayer = connect()) {
            authenticate(first, 32);
            authenticate(second, 32);
            authenticate(otherPlayer, 33);

            rabbit.publishToClient("outbound.test", """
                    {
                      "target": {"@type": "player", "player_id": 32},
                      "message": {"command": "custom_notice", "request_id": "out-2"}
                    }""");

            String expected = """
                              {"command": "custom_notice", "request_id": "out-2"}""";
            JSONAssert.assertEquals(expected, first.receive(), JSONCompareMode.NON_EXTENSIBLE);
            JSONAssert.assertEquals(expected, second.receive(), JSONCompareMode.NON_EXTENSIBLE);
            otherPlayer.assertNoMessage(NO_MESSAGE_WAIT);
        }
    }

    @Test
    void outboundMessageIsDeliveredToEverySession() throws Exception {
        try (LobbyTestClient first = connect(); LobbyTestClient second = connect()) {
            authenticate(first, 34);
            authenticate(second, 35);

            rabbit.publishToClient("outbound.test", """
                    {
                      "target": {"@type": "all"},
                      "message": {"command": "custom_notice", "request_id": "out-3"}
                    }""");

            String expected = """
                              {"command": "custom_notice", "request_id": "out-3"}""";
            JSONAssert.assertEquals(expected, first.receive(), JSONCompareMode.NON_EXTENSIBLE);
            JSONAssert.assertEquals(expected, second.receive(), JSONCompareMode.NON_EXTENSIBLE);
        }
    }

    @Test
    void outboundConnectionMessageIsSerializedAsTyped() throws Exception {
        try (LobbyTestClient client = connect()) {
            long sessionId = authenticate(client, 36);

            rabbit.publishToClient("outbound.test", """
                    {
                      "target": {"@type": "session", "session_id": %d},
                      "message": {"command": "ping", "request_id": "ping-from-service"}
                    }""".formatted(sessionId));

            JSONAssert.assertEquals("""
                                    {"command": "ping", "request_id": "ping-from-service"}""", client.receive(),
                                    JSONCompareMode.NON_EXTENSIBLE);
        }
    }

    @Test
    void kickNoticeIsDeliveredAndClosesConnection() throws Exception {
        try (LobbyTestClient client = connect()) {
            long sessionId = authenticate(client, 37);

            rabbit.publishToClient("outbound.test", """
                    {
                      "target": {"@type": "player", "player_id": 37},
                      "message": {"command": "notice", "request_id": "kick-1", "style": "kick", "text": "Bye"}
                    }""");

            JSONAssert.assertEquals("""
                                    {"command": "notice", "request_id": "kick-1", "style": "kick", "text": "Bye"}""",
                                    client.receive(), JSONCompareMode.NON_EXTENSIBLE);
            client.awaitClosedByServer();
            awaitPlayerSessionUpdate(sessionId, "gone");
        }
    }

    @Test
    void playerSessionRequestIsAnsweredOnReplyToQueue() throws Exception {
        try (LobbyTestClient client = connect()) {
            long sessionId = authenticate(client, 38);
            rabbit.requestPlayerSessions();

            Received reply = rabbit.playerSessionReplies().next(received -> json(received).path("session_id").longValue() == sessionId);
            JSONAssert.assertEquals("""
                                    {
                                      "player_id": 38,
                                      "session_id": %d,
                                      "ip_address": "%s",
                                      "state": {"@type": "existing", "seconds_to_expiry": 300}
                                    }""".formatted(sessionId, CLIENT_IP), reply.body(), JSONCompareMode.NON_EXTENSIBLE);
        }
    }
}
