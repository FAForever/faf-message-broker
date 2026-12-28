package com.faforever.messagebroker.message;

import com.faforever.messagebroker.config.FAFProperties;
import com.faforever.messagebroker.domain.LobbyCommandSchema;
import com.faforever.messagebroker.interceptor.cdi.MDCPopulated;
import com.faforever.messagebroker.message.client.ConnectionMessage;
import com.faforever.messagebroker.message.client.FailedMessage;
import com.faforever.messagebroker.message.client.PassthroughMessage;
import com.faforever.messagebroker.message.client.ProtocolMessage;
import com.faforever.messagebroker.message.service.InboundPassthroughMessage;
import com.faforever.messagebroker.message.service.LobbySchemaDetails;
import com.faforever.messagebroker.message.service.OutboundPassthroughMessage;
import com.faforever.messagebroker.message.service.OutboundTarget;
import com.faforever.messagebroker.message.service.PlayerSessionState;
import com.faforever.messagebroker.micrometer.ProtocolMessageCommandResolver;
import com.faforever.messagebroker.session.SessionHandler;
import com.github.victools.jsonschema.generator.SchemaKeyword;
import com.github.victools.jsonschema.generator.SchemaVersion;
import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import io.micrometer.core.annotation.Counted;
import io.micrometer.core.annotation.Timed;
import io.micrometer.core.aop.MeterTag;
import io.quarkus.scheduler.Scheduled;
import io.smallrye.common.annotation.RunOnVirtualThread;
import io.smallrye.reactive.messaging.rabbitmq.IncomingRabbitMQMetadata;
import io.smallrye.reactive.messaging.rabbitmq.OutgoingRabbitMQMetadata;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@ApplicationScoped
public class MessageBroker {

    private final FAFProperties fafProperties;

    private final Emitter<Map<String, String>> schemaRequestEmitter;
    private final Emitter<InboundPassthroughMessage> lobbyMessageEmitter;
    private final Emitter<PlayerSessionState> playerConnectionEmitter;

    private final LobbyCommandSchemaRepository lobbyCommandSchemaRepository;

    private final MessageMetrics messageMetrics;

    private final Map<LobbySchemaKey, LobbySchemaRoute> lobbySchemas = new ConcurrentHashMap<>();
    private final Map<Long, SessionHandler> sessionHandlerMap = new ConcurrentHashMap<>();
    private final Map<Integer, Set<SessionHandler>> playerSessionMap = new ConcurrentHashMap<>();
    private final Schema gameSchema;

    private final SchemaRegistry schemaRegistry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);

    MessageBroker(FAFProperties fafProperties,
                         @Channel("lobby-schema-request") Emitter<Map<String, String>> schemaRequestEmitter,
                         @Channel("lobby-inbound") Emitter<InboundPassthroughMessage> lobbyMessageEmitter,
                         @Channel("player-connection") Emitter<PlayerSessionState> playerConnectionEmitter,
                         LobbyCommandSchemaRepository lobbyCommandSchemaRepository, MessageMetrics messageMetrics) {
        this.fafProperties = fafProperties;
        this.schemaRequestEmitter = schemaRequestEmitter;
        this.lobbyMessageEmitter = lobbyMessageEmitter;
        this.playerConnectionEmitter = playerConnectionEmitter;
        this.lobbyCommandSchemaRepository = lobbyCommandSchemaRepository;
        this.gameSchema = schemaRegistry.getSchema(SchemaLocation.of("gpg"),
                                                   PassthroughMessage.GPG.GAME_PASSTHROUGH_SCHEMA, InputFormat.JSON);
        this.messageMetrics = messageMetrics;
        messageMetrics.monitor(sessionHandlerMap, playerSessionMap, lobbySchemas);
    }

    @PostConstruct
    void loadSchemas() {
        lobbyCommandSchemaRepository.loadAll().stream().map(lobbyCommandSchema -> {
            LobbySchemaDetails.Direction direction = switch (lobbyCommandSchema.getId().direction()) {
                case OUTBOUND -> LobbySchemaDetails.Direction.OUTBOUND;
                case INBOUND -> LobbySchemaDetails.Direction.INBOUND;
            };
            String command = lobbyCommandSchema.getId().command();
            ObjectNode schema = lobbyCommandSchema.getSchema();
            return new LobbySchemaDetails(command, direction, schema, lobbyCommandSchema.getRoute());
        }).forEach(this::registerSchema);
        schemaRequestEmitter.send(Message.of(Map.of()));
    }

    @Incoming("lobby-schema-registration")
    @Counted("faf.schema.registrations")
    @RunOnVirtualThread
    void handleLobbySchemaRegistration(LobbySchemaDetails lobbySchemaDetails) {
        saveSchemaDetails(lobbySchemaDetails);
        registerSchema(lobbySchemaDetails);
    }

    private void saveSchemaDetails(LobbySchemaDetails lobbySchemaDetails) {
        ObjectNode jsonSchema = lobbySchemaDetails.schema();
        String command = lobbySchemaDetails.command();

        LobbyCommandSchema.Direction direction = switch (lobbySchemaDetails.direction()) {
            case INBOUND -> LobbyCommandSchema.Direction.INBOUND;
            case OUTBOUND -> LobbyCommandSchema.Direction.OUTBOUND;
        };
        LobbyCommandSchema.Id id = new LobbyCommandSchema.Id(command, direction);


        LobbyCommandSchema lobbyCommandSchema = new LobbyCommandSchema(id, jsonSchema, lobbySchemaDetails.route());

        lobbyCommandSchemaRepository.save(lobbyCommandSchema);
    }

    private void registerSchema(LobbySchemaDetails lobbySchemaDetails) {
        LobbySchemaKey lobbySchemaKey = new LobbySchemaKey(lobbySchemaDetails.command(),
                                                           lobbySchemaDetails.direction());
        ObjectNode schemaNode = lobbySchemaDetails.schema();
        schemaNode.withObjectProperty(SchemaKeyword.TAG_PROPERTIES.forVersion(SchemaVersion.DRAFT_2020_12))
                  .withObject("request_id")
                  .putIfAbsent(SchemaKeyword.TAG_TYPE.forVersion(SchemaVersion.DRAFT_2020_12),
                               new StringNode("string"));
        Schema schema = schemaRegistry.getSchema(SchemaLocation.of(lobbySchemaDetails.command()), schemaNode);
        lobbySchemas.put(lobbySchemaKey, new LobbySchemaRoute(lobbySchemaDetails.route(), schema));
    }


    @Timed(value = "faf.player.updates", histogram = true)
    @Scheduled(every = "${faf.player-session-status-refresh-period}",
               skipExecutionIf = Scheduled.ApplicationNotRunning.class,
               concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    @RunOnVirtualThread
    void sendPlayerSessionUpdates() {
        playerSessionMap.entrySet()
                        .stream()
                        .flatMap(entry -> entry.getValue()
                                               .stream()
                                               .map(sessionHandler -> new PlayerSessionState(entry.getKey(),
                                                                                             sessionHandler.sessionId(),
                                                                                             sessionHandler.remoteIp(),
                                                                                             new PlayerSessionState.State.Existing(
                                                                                                     fafProperties.playerSessionStatusExpiry(),
                                                                                                     sessionHandler.userAgent()))))
                        .forEach(playerConnectionEmitter::send);
    }

    @Timed(value = "faf.ping", histogram = true)
    @Scheduled(every = "${reference.faf.ping-interval}",
               skipExecutionIf = Scheduled.ApplicationNotRunning.class,
               concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    @RunOnVirtualThread
    void sendPing() {
        sendMessageToAll(new ConnectionMessage.Ping(UUID.randomUUID().toString()));
    }

    @Incoming("player-active-request")
    @Counted("faf.player.session.requests")
    @RunOnVirtualThread
    CompletionStage<Void> handlePlayerSessionRequest(Message<Object> message) {
        Metadata metadata = message.getMetadata(IncomingRabbitMQMetadata.class)
                                   .map(IncomingRabbitMQMetadata::getReplyTo)
                                   .map(replyTo -> OutgoingRabbitMQMetadata.builder()
                                                                           .withRoutingKey(replyTo)
                                                                           .withExchange("")
                                                                           .build())
                                   .map(Metadata::of)
                                   .orElse(Metadata.of());
        playerSessionMap.entrySet()
                        .stream()
                        .flatMap(entry -> entry.getValue()
                                               .stream()
                                               .map(sessionHandler -> new PlayerSessionState(entry.getKey(),
                                                                                             sessionHandler.sessionId(),
                                                                                             sessionHandler.remoteIp(),
                                                                                             new PlayerSessionState.State.Existing(
                                                                                                     fafProperties.playerSessionStatusExpiry(),
                                                                                                     sessionHandler.userAgent()))))
                        .map(playerSessionState -> Message.of(playerSessionState, metadata))
                        .forEach(playerConnectionEmitter::send);

        return message.ack();
    }

    @Timed(value = "faf.messages", extraTags = {"direction", "inbound"}, histogram = true)
    public void handleInboundMessage(InboundPassthroughMessage inboundLobbyMessage) {
        switch (inboundLobbyMessage.message()) {
            case PassthroughMessage.Lobby lobbyPassthrough -> {
                String command = lobbyPassthrough.command();
                LobbySchemaRoute lobbySchemaRoute = lobbySchemas.get(
                        new LobbySchemaKey(command, LobbySchemaDetails.Direction.INBOUND));
                String route;
                if (lobbySchemaRoute == null) {
                    messageMetrics.unknownMessageReceived();
                    if (!fafProperties.publishUnknownMessages()) {
                        LOG.info("Unknown message type: {}", lobbyPassthrough.message());
                        sendFailedMessage(inboundLobbyMessage, "Unknown message received", "message.unknown",
                                          List.of("Unknown command: " + command));
                        return;
                    }
                    route = fafProperties.unknownMessageRoute();
                } else {
                    List<String> errors = validate(lobbySchemaRoute.schema(), lobbyPassthrough);
                    if (!errors.isEmpty()) {
                        messageMetrics.invalidLobbyMessageReceived(command);
                        sendFailedMessage(inboundLobbyMessage, "Invalid message received", "message.invalid", errors);
                        return;
                    }
                    route = lobbySchemaRoute.route();
                }

                publishInbound(inboundLobbyMessage, "inbound.faf." + route + "." + command);
            }
            case PassthroughMessage.GPG gpgPassthrough -> {
                List<String> errors = validate(gameSchema, gpgPassthrough);
                if (!errors.isEmpty()) {
                    messageMetrics.invalidGameMessageReceived();
                    sendFailedMessage(inboundLobbyMessage, "Invalid message received", "message.invalid", errors);
                    return;
                }

                publishInbound(inboundLobbyMessage, "inbound.gpg." + gpgPassthrough.command());
            }
        }
    }

    private static List<String> validate(Schema schema, PassthroughMessage passthroughMessage) {
        List<Error> errors = schema.validate(passthroughMessage.message());
        if (!errors.isEmpty()) {
            LOG.warn("Invalid message received. Error: {}, Message: {}", errors, passthroughMessage.message());
        }
        return errors.stream().map(MessageBroker::describe).toList();
    }

    /// The instance location is a JSON Pointer, which is empty for errors on the message itself.
    private static String describe(Error error) {
        String location = error.getInstanceLocation().toString();
        return location.isEmpty() ? error.getMessage() : location + ": " + error.getMessage();
    }

    private void publishInbound(InboundPassthroughMessage inboundLobbyMessage, String routingKey) {
        OutgoingRabbitMQMetadata metadata = OutgoingRabbitMQMetadata.builder().withRoutingKey(routingKey).build();
        lobbyMessageEmitter.send(Message.of(inboundLobbyMessage, Metadata.of(metadata)));
    }

    private void sendFailedMessage(InboundPassthroughMessage inboundLobbyMessage, String message, String messageKey,
                                   List<String> errors) {
        sendMessageToSession(inboundLobbyMessage.sessionId(),
                             new FailedMessage(inboundLobbyMessage.message().requestId(), message, messageKey,
                                               errors));
    }

    @MDCPopulated
    @Incoming("lobby-outbound")
    @Timed(value = "faf.messages", extraTags = {"direction", "outbound"}, histogram = true)
    @RunOnVirtualThread
    void handleOutboundMessage(@MeterTag(value = "command",
                                         resolver = ProtocolMessageCommandResolver.class) OutboundPassthroughMessage outboundPassthroughMessage) {
        ProtocolMessage.Outgoing message = outboundPassthroughMessage.message();
        switch (outboundPassthroughMessage.target()) {
            case OutboundTarget.Session(long sessionId) -> sendMessageToSession(sessionId, message);
            case OutboundTarget.Player(int playerId) -> sendMessageToPlayer(playerId, message);
            case OutboundTarget.All() -> sendMessageToAll(message);
        }
    }

    private void sendMessageToAll(ProtocolMessage.Outgoing message) {
        sessionHandlerMap.values().forEach(sessionHandler -> sessionHandler.send(message));
    }

    private void sendMessageToPlayer(int playerId, ProtocolMessage.Outgoing message) {
        Set<SessionHandler> playerSessions = playerSessionMap.getOrDefault(playerId, Set.of());
        if (playerSessions.isEmpty()) {
            LOG.warn("No active sessions for player");
            return;
        }

        playerSessions.forEach(sessionHandler -> sessionHandler.send(message));
    }

    private void sendMessageToSession(long sessionId, ProtocolMessage.Outgoing message) {
        SessionHandler sessionHandler = sessionHandlerMap.get(sessionId);
        if (sessionHandler == null) {
            LOG.warn("No active session for session id");
            return;
        }

        sessionHandler.send(message);
    }

    public void registerSession(int playerId, SessionHandler sessionHandler) {
        LOG.info("Session registered");
        long sessionId = sessionHandler.sessionId();
        SessionHandler mappedSessionHandler = sessionHandlerMap.putIfAbsent(sessionId, sessionHandler);
        if (mappedSessionHandler != null && mappedSessionHandler != sessionHandler) {
            throw new IllegalStateException("Existing session for id %d".formatted(sessionId));
        }

        playerSessionMap.compute(playerId, (_, sessions) -> {
            if (sessions == null) {
                sessions = ConcurrentHashMap.newKeySet();
            }
            sessions.add(sessionHandler);
            return sessions;
        });
        playerConnectionEmitter.send(new PlayerSessionState(playerId, sessionId, sessionHandler.remoteIp(),
                                                            new PlayerSessionState.State.New(
                                                                    fafProperties.playerSessionStatusExpiry(),
                                                                    sessionHandler.userAgent())));

        messageMetrics.updateUserAgents(List.copyOf(sessionHandlerMap.values()));
    }

    public void unregisterSession(int playerId, SessionHandler sessionHandler) {
        LOG.info("Session unregistered");
        long sessionId = sessionHandler.sessionId();

        if (!sessionHandlerMap.remove(sessionId, sessionHandler)) {
            LOG.warn("Session controller not associated with session");
            return;
        }

        playerConnectionEmitter.send(new PlayerSessionState(playerId, sessionId, sessionHandler.remoteIp(),
                                                            new PlayerSessionState.State.Gone()));
        playerSessionMap.compute(playerId, (_, sessions) -> {
            if (sessions == null || !sessions.remove(sessionHandler)) {
                LOG.warn("Session controller not associated with player");
                return null;
            }

            return sessions.isEmpty() ? null : sessions;
        });

        messageMetrics.updateUserAgents(List.copyOf(sessionHandlerMap.values()));
    }

    private record LobbySchemaKey(
            String command,
            LobbySchemaDetails.Direction direction
    ) {}

    private record LobbySchemaRoute(
            String route,
            Schema schema
    ) {}
}
