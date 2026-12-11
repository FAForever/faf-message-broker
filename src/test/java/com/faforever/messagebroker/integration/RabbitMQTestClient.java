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

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;

/// Plays the part of the backend services in the integration tests, through its own SmallRye RabbitMQ channels on the
/// broker Dev Services started. The channels are configured in the `%test` profile of `application.yml`, with the
/// routing keys from `reference.faf.routing-key`. The incoming queues are bound at startup, so they receive everything
/// the application publishes during the tests.
@ApplicationScoped
class RabbitMQTestClient {

    static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final Emitter<String> lobbyEmitter;
    private final Emitter<String> clientEmitter;
    private final String playerSessionRequestRoutingKey;
    private final String playerSessionReplyQueue;

    private final Subscription playerSessionUpdates = new Subscription("player session updates");
    private final Subscription inboundMessages = new Subscription("inbound messages");
    private final Subscription playerSessionReplies = new Subscription("player session replies");

    RabbitMQTestClient(@Channel("test-lobby") Emitter<String> lobbyEmitter,
                       @Channel("test-client") Emitter<String> clientEmitter,
                       @ConfigProperty(name = "reference.faf.routing-key.player-session-request")
                       String playerSessionRequestRoutingKey,
                       @ConfigProperty(name = "mp.messaging.incoming.test-player-session-replies.queue.name")
                       String playerSessionReplyQueue) {
        this.lobbyEmitter = lobbyEmitter;
        this.clientEmitter = clientEmitter;
        this.playerSessionRequestRoutingKey = playerSessionRequestRoutingKey;
        this.playerSessionReplyQueue = playerSessionReplyQueue;
    }

    @Incoming("test-player-session-updates")
    CompletionStage<Void> onPlayerSessionUpdate(Message<Object> message) {
        return record(playerSessionUpdates, message);
    }

    @Incoming("test-inbound-messages")
    CompletionStage<Void> onInboundMessage(Message<Object> message) {
        return record(inboundMessages, message);
    }

    @Incoming("test-player-session-replies")
    CompletionStage<Void> onPlayerSessionReply(Message<Object> message) {
        return record(playerSessionReplies, message);
    }

    private static CompletionStage<Void> record(Subscription subscription, Message<Object> message) {
        IncomingRabbitMQMetadata metadata = message.getMetadata(IncomingRabbitMQMetadata.class).orElseThrow();
        subscription.deliveries.add(new Received(metadata.getRoutingKey(),
                                                 new String(metadata.getBody(), StandardCharsets.UTF_8),
                                                 metadata.getContentType(), metadata.getDeliveryMode()));
        return message.ack();
    }

    /// Messages the application published with the `player-session-update` routing key on the lobby exchange.
    public Subscription playerSessionUpdates() {
        return playerSessionUpdates;
    }

    /// Messages the application published with a routing key matching the `inbound` pattern on the client exchange.
    public Subscription inboundMessages() {
        return inboundMessages;
    }

    /// Replies to [#requestPlayerSessions()].
    public Subscription playerSessionReplies() {
        return playerSessionReplies;
    }

    /// Drops everything received so far, so a test only sees what it caused.
    public void clear() {
        playerSessionUpdates.deliveries.clear();
        inboundMessages.deliveries.clear();
        playerSessionReplies.deliveries.clear();
    }

    /// Publishes a JSON message on the lobby exchange and waits until the broker has accepted it.
    public void publishToLobby(String routingKey, String json) {
        publish(lobbyEmitter, routingKey, json, null);
    }

    /// Publishes a JSON message on the client exchange and waits until the broker has accepted it.
    public void publishToClient(String routingKey, String json) {
        publish(clientEmitter, routingKey, json, null);
    }

    /// Asks the application for the state of all its sessions. The replies arrive on [#playerSessionReplies()].
    public void requestPlayerSessions() {
        publish(lobbyEmitter, playerSessionRequestRoutingKey, "{}", playerSessionReplyQueue);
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

    /// A message the application published, with the raw JSON body and the properties the tests check.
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

        public Received next() throws InterruptedException {
            return next(_ -> true);
        }

        public Received nextWithRoutingKey(String routingKey) throws InterruptedException {
            return next(received -> received.routingKey().equals(routingKey));
        }

        /// Returns the next message matching the filter, discarding the messages before it.
        public Received next(Predicate<Received> filter) throws InterruptedException {
            Received received;
            while ((received = deliveries.poll(TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)) != null) {
                if (filter.test(received)) {
                    return received;
                }
            }
            return fail("No matching message received on " + name + " within " + TIMEOUT);
        }

        public void assertNoMessage(Duration wait) throws InterruptedException {
            Received received = deliveries.poll(wait.toMillis(), TimeUnit.MILLISECONDS);
            assertNull(received, () -> "Unexpected message on " + name + ": " + received);
        }
    }
}
