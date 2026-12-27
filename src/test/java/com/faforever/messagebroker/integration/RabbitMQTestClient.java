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

/// Plays the backend services. Its incoming queues are bound with `#` at startup, so they record every message on
/// their exchange, including the ones this client publishes itself.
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
                                                 metadata.getContentType(), metadata.getDeliveryMode(),
                                                 metadata.getExpiration()));
        return message.ack();
    }

    public Subscription lobbyMessages() {
        return lobbyMessages;
    }

    public Subscription clientMessages() {
        return clientMessages;
    }

    public void clear() {
        lobbyMessages.deliveries.clear();
        clientMessages.deliveries.clear();
    }

    public void publishToLobby(String routingKey, String json) {
        publish(lobbyEmitter, routingKey, json, null);
    }

    public void publishToClient(String routingKey, String json) {
        publish(clientEmitter, routingKey, json, null);
    }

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

    public record Received(
            String routingKey,
            String body,
            @Nullable String contentType,
            @Nullable Integer deliveryMode,
            @Nullable String expiration
    ) {}

    public static final class Subscription {

        private final String name;
        private final BlockingQueue<Received> deliveries = new LinkedBlockingQueue<>();

        private Subscription(String name) {
            this.name = name;
        }

        /// Discards the messages before the match.
        public Received next(String routingKey) throws InterruptedException {
            return next(routingKey, _ -> true);
        }

        /// Discards the messages before the match.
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
