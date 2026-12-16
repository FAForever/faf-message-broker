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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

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

    /// Sends `realIp` in the header the reverse proxy sets in production.
    public static LobbyTestClient connect(BasicWebSocketConnector connector, URI endpoint, String realIp) {
        return new LobbyTestClient(connector.baseUri(endpoint).addHeader("X-Real-IP", realIp));
    }

    public void send(String json) {
        connection.sendText(json).await().atMost(TIMEOUT);
    }

    /// Asserts that each frame holds exactly one newline-terminated message, which clients rely on.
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
