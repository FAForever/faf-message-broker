package com.faforever.messagebroker.integration;

import io.quarkus.websockets.next.BasicWebSocketConnector;
import io.quarkus.websockets.next.CloseReason;
import io.quarkus.websockets.next.WebSocketClientConnection;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/// A FAF client talking to the WebSocket endpoint of the application under test, using the Quarkus WebSockets Next
/// client. Open it with try-with-resources so the connection is closed when the test ends.
final class LobbyTestClient implements AutoCloseable {

    private static final Duration TIMEOUT = RabbitMQTestClient.TIMEOUT;

    private final BlockingQueue<String> received = new LinkedBlockingQueue<>();
    private final CompletableFuture<CloseReason> closed = new CompletableFuture<>();
    private final WebSocketClientConnection connection;

    private LobbyTestClient(BasicWebSocketConnector connector) {
        this.connection = connector.executionModel(BasicWebSocketConnector.ExecutionModel.VIRTUAL_THREAD)
                                   .onTextMessage((_, message) -> received.add(message))
                                   .onClose((_, reason) -> closed.complete(reason))
                                   .connect()
                                   .await()
                                   .atMost(TIMEOUT);
    }

    /// Connects to the endpoint with a new connector, sending `realIp` in the real IP header like the reverse proxy
    /// does.
    public static LobbyTestClient connect(BasicWebSocketConnector connector, URI endpoint, String realIp) {
        return new LobbyTestClient(connector.baseUri(endpoint).addHeader("X-Real-IP", realIp));
    }

    public void send(String json) {
        connection.sendText(json).await().atMost(TIMEOUT);
    }

    /// Returns the next message without its terminating newline. Asserts that each text message holds exactly one
    /// newline-terminated message, which is what clients rely on.
    public String receive() throws InterruptedException {
        String frame = received.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        if (frame == null) {
            return fail("No message received within " + TIMEOUT);
        }
        assertTrue(frame.endsWith("\n"), () -> "Message is not newline terminated: " + frame);
        String message = frame.substring(0, frame.length() - 1);
        assertEquals(-1, message.indexOf('\n'), () -> "Frame holds more than one message: " + frame);
        return message;
    }

    public void assertNoMessage(Duration wait) throws InterruptedException {
        String frame = received.poll(wait.toMillis(), TimeUnit.MILLISECONDS);
        assertNull(frame, () -> "Unexpected message received: " + frame);
    }

    /// Waits for the server to close the connection.
    public void awaitClosedByServer() throws InterruptedException, ExecutionException {
        try {
            closed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException _) {
            fail("Connection was not closed by the server within " + TIMEOUT);
        }
    }

    @Override
    public void close() {
        if (!connection.isClosed()) {
            connection.close().await().atMost(TIMEOUT);
        }
    }
}
