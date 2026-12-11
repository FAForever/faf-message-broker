package com.faforever.messagebroker.integration;

import com.faforever.messagebroker.integration.RabbitMQTestClient.Received;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusTest;
import org.junit.jupiter.api.Test;
import org.skyscreamer.jsonassert.JSONAssert;
import org.skyscreamer.jsonassert.JSONCompareMode;

import java.time.Duration;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/// Exercises the connection protocol (ping, session, authentication) through the WebSocket endpoint, the player
/// session updates the broker publishes to RabbitMQ as sessions come and go, and passthrough messages reaching
/// RabbitMQ.
@QuarkusTest
@WithTestResource(JwtKeyTestResource.class)
class LobbyWebSocketIntegrationTest extends IntegrationTestBase {

    @Test
    void pingIsAnsweredWithPong() throws Exception {
        try (LobbyTestClient client = connect()) {
            client.send("""
                        {"command": "ping", "request_id": "ping-1"}""");

            JSONAssert.assertEquals("""
                                    {"command": "pong", "request_id": "ping-1"}""", client.receive(),
                                    JSONCompareMode.NON_EXTENSIBLE);
        }
    }

    @Test
    void askSessionReturnsSessionId() throws Exception {
        try (LobbyTestClient client = connect()) {
            client.send("""
                        {"command": "ask_session", "request_id": "session-1", "user_agent": "faf-client", "version": "2.0"}""");

            String response = client.receive();
            long sessionId = jsonMapper.readTree(response).get("session").longValue();
            JSONAssert.assertEquals("""
                                    {"command": "session", "request_id": "session-1", "session": %d}""".formatted(
                    sessionId), response, JSONCompareMode.NON_EXTENSIBLE);
        }
    }

    @Test
    void closingConnectionPublishesGonePlayerSession() throws Exception {
        long sessionId;
        try (LobbyTestClient client = connect()) {
            sessionId = authenticate(client, 11);
        }

        Received gone = rabbit.playerSessionUpdates().next(
                received -> json(received).path("session_id").longValue() == sessionId);
        JSONAssert.assertEquals("""
                                {
                                  "player_id": 11,
                                  "session_id": %d,
                                  "ip_address": "%s",
                                  "state": {"@type": "gone"}
                                }""".formatted(sessionId, CLIENT_IP), gone.body(),
                                JSONCompareMode.NON_EXTENSIBLE);
        assertEquals("application/json", gone.contentType());
        assertEquals(2, gone.deliveryMode(), "player session updates must be persistent");
    }

    @Test
    void newPlayerSessionIsPublishedOnAuthentication() throws Exception {
        try (LobbyTestClient client = connect()) {
            client.send("""
                        {"command": "ask_session", "request_id": "session-1"}""");
            long sessionId = jsonMapper.readTree(client.receive()).get("session").longValue();

            client.send("""
                        {"command": "auth", "request_id": "auth-1", "token": "%s", "unique_id": "uid"}""".formatted(
                    accessToken(12, Set.of("lobby"))));

            Received update = rabbit.playerSessionUpdates().next(
                    received -> json(received).path("session_id").longValue() == sessionId);
            JSONAssert.assertEquals("""
                                    {
                                      "player_id": 12,
                                      "session_id": %d,
                                      "ip_address": "%s",
                                      "state": {"@type": "new", "seconds_to_expiry": 300}
                                    }""".formatted(sessionId, CLIENT_IP), update.body(),
                                    JSONCompareMode.NON_EXTENSIBLE);
            assertEquals("application/json", update.contentType());
            assertEquals(2, update.deliveryMode(), "player session updates must be persistent");
        }
    }

    @Test
    void invalidTokenIsRejectedAndConnectionClosed() throws Exception {
        try (LobbyTestClient client = connect()) {
            client.send("""
                        {"command": "auth", "request_id": "auth-1", "token": "not-a-jwt", "unique_id": "uid"}""");

            JSONAssert.assertEquals("""
                                    {
                                      "command": "authentication_failed",
                                      "request_id": "auth-1",
                                      "reason_key": "invalid_token",
                                      "text": "Invalid access token provided"
                                    }""", client.receive(), JSONCompareMode.NON_EXTENSIBLE);
            client.awaitClosedByServer();
        }
    }

    @Test
    void tokenWithoutLobbyScopeIsRejectedAndConnectionClosed() throws Exception {
        try (LobbyTestClient client = connect()) {
            client.send("""
                        {"command": "auth", "request_id": "auth-1", "token": "%s", "unique_id": "uid"}""".formatted(
                    accessToken(13, Set.of("openid"))));

            JSONAssert.assertEquals("""
                                    {
                                      "command": "authentication_failed",
                                      "request_id": "auth-1",
                                      "reason_key": "invalid_scope",
                                      "text": "Token does not have permission to login to the lobby server"
                                    }""", client.receive(), JSONCompareMode.NON_EXTENSIBLE);
            client.awaitClosedByServer();
        }
    }

    @Test
    void secondAuthenticationIsRejected() throws Exception {
        try (LobbyTestClient client = connect()) {
            long sessionId = authenticate(client, 14);

            client.send("""
                        {"command": "auth", "request_id": "auth-2", "token": "%s", "unique_id": "uid"}""".formatted(
                    accessToken(14, Set.of("lobby"))));

            JSONAssert.assertEquals("""
                                    {
                                      "command": "authentication_failed",
                                      "request_id": "auth-2",
                                      "reason_key": "prev_auth",
                                      "text": "Connection previously authenticated"
                                    }""", client.receive(), JSONCompareMode.NON_EXTENSIBLE);
            client.awaitClosedByServer();
            awaitPlayerSessionUpdate(sessionId, "gone");
        }
    }

    @Test
    void validPassthroughMessageSentBeforeAuthenticationIsPublishedOnceAuthenticated() throws Exception {
        String command = registerInboundSchema("game");

        try (LobbyTestClient client = connect()) {
            client.send("""
                        {"command": "%s", "request_id": "passthrough-1", "value": "hello"}""".formatted(command));
            rabbit.inboundMessages().assertNoMessage(Duration.ofMillis(500));

            long sessionId = authenticate(client, 15);

            Received published = rabbit.inboundMessages().nextWithRoutingKey("inbound.faf.game." + command);
            JSONAssert.assertEquals("""
                                    {
                                      "session_id": %d,
                                      "player_id": 15,
                                      "message": {"command": "%s", "request_id": "passthrough-1", "value": "hello"}
                                    }""".formatted(sessionId, command), published.body(),
                                    JSONCompareMode.NON_EXTENSIBLE);
            assertEquals("application/json", published.contentType());
            assertEquals(2, published.deliveryMode(), "inbound messages must be persistent");
        }
    }
}
