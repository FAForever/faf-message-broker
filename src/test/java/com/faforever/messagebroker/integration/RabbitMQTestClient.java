package com.faforever.messagebroker.integration;

import io.smallrye.reactive.messaging.rabbitmq.IncomingRabbitMQMetadata;
import io.smallrye.reactive.messaging.rabbitmq.OutgoingRabbitMQMetadata;
import jakarta.enterprise.context.ApplicationScoped;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.fail;

/// Plays the part of the backend services in the integration tests, through its own SmallRye RabbitMQ channels on the
/// broker Dev Services started. The channels are configured in the `%test` profile of `application.yml`: one outgoing
/// channel per exchange, and one incoming channel per exchange whose queue is bound with `#`, so it records every
/// message published on that exchange, including the ones this client publishes itself. The queues are bound at
/// startup, so they receive everything published during the tests. Tests pick the messages they expect by routing key.
@ApplicationScoped
class RabbitMQTestClient {

    static final Duration TIMEOUT = Duration.ofSeconds(10);

    /// The queue of the incoming lobby channel, named after the channel. Replies to [#requestPlayerSessions()] are sent
    /// to it through the default exchange, so they arrive with this queue name as routing key.
    static final String LOBBY_QUEUE = "test-lobby-messages";
    private static final String CLIENT_QUEUE = "test-client-messages";

    private final Emitter<String> lobbyEmitter;
    private final Emitter<String> clientEmitter;
    private final String playerSessionRequestRoutingKey;

    private final Subscription lobbyMessages = new Subscription("lobby exchange");
    private final Subscription clientMessages = new Subscription("client exchange");

    RabbitMQTestClient(@Channel("test-lobby") Emitter<String> lobbyEmitter,
                       @Channel("test-client") Emitter<String> clientEmitter,
                       @ConfigProperty(name = "reference.faf.routing-key.player-session-request")
                       String playerSessionRequestRoutingKey) {
        this.lobbyEmitter = lobbyEmitter;
        this.clientEmitter = clientEmitter;
        this.playerSessionRequestRoutingKey = playerSessionRequestRoutingKey;
    }

    @Incoming(LOBBY_QUEUE)
    CompletionStage<Void> onLobbyMessage(Message<Object> message) {
        return record(lobbyMessages, message);
    }

    @Incoming(CLIENT_QUEUE)
    CompletionStage<Void> onClientMessage(Message<Object> message) {
        return record(clientMessages, message);
    }

    private static CompletionStage<Void> record(Subscription subscription, Message<Object> message) {
        IncomingRabbitMQMetadata metadata = message.getMetadata(IncomingRabbitMQMetadata.class).orElseThrow();
        subscription.deliveries.add(new Received(metadata.getRoutingKey(),
                                                 new String(metadata.getBody(), StandardCharsets.UTF_8),
                                                 metadata.getContentType(), metadata.getDeliveryMode()));
        return message.ack();
    }

    /// Every message published on the lobby exchange (schemas, session states, session requests), and the replies to
    /// [#requestPlayerSessions()].
    public Subscription lobbyMessages() {
        return lobbyMessages;
    }

    /// Every message published on the client exchange: client messages for the services and messages for clients.
    public Subscription clientMessages() {
        return clientMessages;
    }

    /// Drops everything received so far, so a test only sees what it caused.
    public void clear() {
        lobbyMessages.deliveries.clear();
        clientMessages.deliveries.clear();
    }

    /// Publishes a JSON message on the lobby exchange and waits until the broker has accepted it.
    public void publishToLobby(String routingKey, String json) {
        publish(lobbyEmitter, routingKey, json, null);
    }

    /// Publishes a JSON message on the client exchange and waits until the broker has accepted it.
    public void publishToClient(String routingKey, String json) {
        publish(clientEmitter, routingKey, json, null);
    }

    /// Asks the application for the state of all its sessions. The replies arrive on [#lobbyMessages()] with routing key
    /// [#LOBBY_QUEUE].
    public void requestPlayerSessions() {
        publish(lobbyEmitter, playerSessionRequestRoutingKey, "{}", LOBBY_QUEUE);
    }

    private static void publish(Emitter<String> emitter, String routingKey, String json, @Nullable String replyTo) {
        OutgoingRabbitMQMetadata.Builder metadata = OutgoingRabbitMQMetadata.builder()
                                                                            .withRoutingKey(routingKey)
                                                                            .withContentType("application/json");
        if (replyTo != null) {
            metadata.withReplyTo(replyTo);
        }

        CompletableFuture<@Nullable Void> sent = new CompletableFuture<>();
        emitter.send(Message.of(json, Metadata.of(metadata.build())).withAck(() -> {
            sent.complete(null);
            return CompletableFuture.completedFuture(null);
        }).withNack(failure -> {
            sent.completeExceptionally(failure);
            return CompletableFuture.completedFuture(null);
        }));

        try {
            sent.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing to " + routingKey, e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Unable to publish to " + routingKey, e);
        }
    }

    /// A message published on an exchange, with the raw JSON body and the properties the tests check.
    public record Received(
            String routingKey,
            String body,
            @Nullable String contentType,
            @Nullable Integer deliveryMode
    ) {}

    public static final class Subscription {

        private final String name;
        private final BlockingQueue<Received> deliveries = new LinkedBlockingQueue<>();

        private Subscription(String name) {
            this.name = name;
        }

        /// Returns the next message with the routing key, discarding the messages before it.
        public Received next(String routingKey) throws InterruptedException {
            return next(routingKey, _ -> true);
        }

        /// Returns the next message with the routing key that matches the filter, discarding the messages before it.
        public Received next(String routingKey, Predicate<Received> filter) throws InterruptedException {
            Received received;
            while ((received = deliveries.poll(TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)) != null) {
                if (received.routingKey().equals(routingKey) && filter.test(received)) {
                    return received;
                }
            }
            return fail("No matching message with routing key " + routingKey + " received on " + name + " within " +
                        TIMEOUT);
        }

        /// Asserts that no message with a routing key starting with the prefix arrives within the wait.
        public void assertNoMessage(String routingKeyPrefix, Duration wait) throws InterruptedException {
            long deadline = System.nanoTime() + wait.toNanos();
            long remaining;
            while ((remaining = deadline - System.nanoTime()) > 0) {
                Received received = deliveries.poll(remaining, TimeUnit.NANOSECONDS);
                if (received != null && received.routingKey().startsWith(routingKeyPrefix)) {
                    fail("Unexpected message on " + name + ": " + received);
                }
            }
        }
    }
}
