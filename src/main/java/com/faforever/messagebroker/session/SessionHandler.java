package com.faforever.messagebroker.session;

import com.faforever.messagebroker.config.FAFProperties;
import com.faforever.messagebroker.interceptor.cdi.MDCInterceptor;
import com.faforever.messagebroker.interceptor.cdi.MDCPopulated;
import com.faforever.messagebroker.message.MessageBroker;
import com.faforever.messagebroker.message.client.ConnectionMessage;
import com.faforever.messagebroker.message.client.PassthroughMessage;
import com.faforever.messagebroker.message.client.ProtocolMessage;
import com.faforever.messagebroker.message.service.InboundPassthroughMessage;
import com.faforever.messagebroker.micrometer.ProtocolMessageCommandResolver;
import com.faforever.messagebroker.policy.PolicyClient;
import com.faforever.messagebroker.policy.PolicyContents;
import com.faforever.messagebroker.session.SessionExecutorProducer.Inbound;
import com.faforever.messagebroker.session.SessionExecutorProducer.Outbound;
import io.micrometer.core.annotation.Timed;
import io.micrometer.core.aop.MeterTag;
import io.micrometer.core.instrument.LongTaskTimer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.smallrye.jwt.auth.principal.JWTParser;
import io.smallrye.jwt.auth.principal.ParseException;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.Dependent;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.microprofile.jwt.JsonWebToken;
import org.eclipse.microprofile.rest.client.inject.RestClient;
import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

import java.time.Duration;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

@Slf4j
@Dependent
public class SessionHandler {

    private static final UserAgent NO_USERAGENT = new UserAgent(null, null);

    private final MessageBroker messageBroker;

    private final PolicyClient policyClient;
    private final JWTParser jwtParser;

    private final boolean usePolicyServer;

    private final ThreadPoolExecutor outgoingExecutor;
    private final ThreadPoolExecutor incomingExecutor;
    private final Lock authenticationLock = new ReentrantLock(true);
    private final CountDownLatch authenticatedLatch = new CountDownLatch(1);
    private final AtomicBoolean closed = new AtomicBoolean();

    private final Timer outboundSendTimer;
    private final Timer inboundSendTimer;
    private final LongTaskTimer connectionTimer;

    private UserAgent userAgent = NO_USERAGENT;
    private final long sessionId = new SplittableRandom().nextLong(Long.MAX_VALUE);

    private @Nullable LobbyConnection connection;
    private @Nullable Integer playerId;
    private LongTaskTimer.@Nullable Sample connectionSample;

    public SessionHandler(MessageBroker messageBroker, FAFProperties fafProperties,
                          @RestClient PolicyClient policyClient, JWTParser jwtParser, MeterRegistry meterRegistry,
                          @Inbound ThreadPoolExecutor incomingExecutor, @Outbound ThreadPoolExecutor outgoingExecutor) {
        this.outboundSendTimer = sendTimer(meterRegistry, "outbound");
        this.inboundSendTimer = sendTimer(meterRegistry, "inbound");
        this.connectionTimer = LongTaskTimer.builder("faf.connections")
                                            .minimumExpectedValue(Duration.ofMillis(100))
                                            .maximumExpectedValue(Duration.ofHours(1))
                                            .publishPercentileHistogram()
                                            .register(meterRegistry);
        this.messageBroker = messageBroker;
        this.policyClient = policyClient;
        this.jwtParser = jwtParser;
        this.usePolicyServer = fafProperties.usePolicyServer();
        this.incomingExecutor = incomingExecutor;
        this.outgoingExecutor = outgoingExecutor;
    }

    private static Timer sendTimer(MeterRegistry meterRegistry, String direction) {
        return Timer.builder("faf.send")
                    .tag("direction", direction)
                    .publishPercentileHistogram()
                    .register(meterRegistry);
    }

    private void execute(ThreadPoolExecutor executor, Runnable task) {
        executor.execute(() -> {
            populateMdc();
            try {
                task.run();
            } catch (RuntimeException e) {
                LOG.warn("Unable to process message", e);
            } finally {
                clearMdc();
            }
        });
    }

    private void populateMdc() {
        MDC.put(MDCInterceptor.SESSION_ID, String.valueOf(sessionId));
        Integer playerId = this.playerId;
        if (playerId != null) {
            MDC.put(MDCInterceptor.PLAYER_ID, String.valueOf(playerId));
        }
    }

    private static void clearMdc() {
        MDC.remove(MDCInterceptor.SESSION_ID);
        MDC.remove(MDCInterceptor.PLAYER_ID);
    }

    @MDCPopulated
    public void setConnection(LobbyConnection connection) {
        if (this.connection != null) {
            throw new IllegalStateException("Attempting to start a connection that has already been started");
        }
        if (closed.get()) {
            throw new IllegalStateException("Attempting to set connection when closed");
        }
        this.connection = connection;
        connectionSample = connectionTimer.start();
        LOG.info("Connection established");
    }

    private void setUserAgent(UserAgent userAgent) {
        if (this.userAgent != NO_USERAGENT) {
            LOG.warn("User agent already set for session");
            return;
        }
        LOG.info("Detected user agent {}", userAgent);
        this.userAgent = userAgent;
    }

    @PreDestroy
    void ensureClosed() {
        close();
    }

    /// Closes the session. Only the first call has an effect, later calls return immediately.
    @MDCPopulated
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }

        LOG.debug("Closing session");

        authenticationLock.lock();
        try {
            Integer playerId = this.playerId;
            if (playerId != null) {
                messageBroker.unregisterSession(playerId, this);
            }
            incomingExecutor.shutdown();
            outgoingExecutor.shutdown();
        } finally {
            authenticationLock.unlock();
        }

        try {
            if (authenticatedLatch.getCount() > 0 || !incomingExecutor.awaitTermination(1, TimeUnit.MINUTES)) {
                incomingExecutor.shutdownNow();
            }
            if (!outgoingExecutor.awaitTermination(1, TimeUnit.MINUTES)) {
                outgoingExecutor.shutdownNow();
            }
        } catch (InterruptedException _) {
            LOG.warn("Interrupted while waiting for queued messages to drain");
            incomingExecutor.shutdownNow();
            outgoingExecutor.shutdownNow();
        }

        LobbyConnection connection = this.connection;
        if (connection != null) {
            connection.close();
        }
        LongTaskTimer.Sample connectionSample = this.connectionSample;
        if (connectionSample != null) {
            connectionSample.stop();
        }
        LOG.info("Session closed");
    }

    @MDCPopulated
    public void send(ProtocolMessage.Outgoing message) {
        execute(outgoingExecutor, () -> {
            LobbyConnection connection = this.connection;
            if (connection == null) {
                throw new IllegalStateException("No connection set for session");
            }
            outboundSendTimer.record(() -> connection.send(message));
        });
        if (isKick(message)) {
            closeLater();
        }
    }

    private void closeLater() {
        Thread.ofVirtual().name("session-" + sessionId + "-close").start(this::close);
    }

    private boolean isKick(ProtocolMessage.Outgoing message) {
        return message instanceof PassthroughMessage.Lobby(_, String command, ObjectNode payload) &&
               "notice".equals(command) &&
               payload.findValue("style") instanceof StringNode value &&
               value.stringValue().equalsIgnoreCase("kick");
    }

    @MDCPopulated
    @Timed(value = "faf.messages.inbound", histogram = true)
    public void accept(@MeterTag(value = "command",
                                 resolver = ProtocolMessageCommandResolver.class) ProtocolMessage.Incoming message) {
        switch (message) {
            case ConnectionMessage.Incoming connectionMessage -> handleConnectionMessage(connectionMessage);
            case PassthroughMessage passthrough -> execute(incomingExecutor, () -> {
                try {
                    authenticatedLatch.await();
                } catch (InterruptedException e) {
                    LOG.info("Message sending interrupted before authentication");
                    Thread.currentThread().interrupt();
                    return;
                }
                Integer playerId = this.playerId;
                if (playerId == null) {
                    throw new IllegalStateException("No playerId set for session");
                }
                inboundSendTimer.record(() -> messageBroker.handleInboundMessage(
                        new InboundPassthroughMessage(sessionId, playerId, passthrough)));
            });
        }
    }

    private void handleConnectionMessage(ConnectionMessage.Incoming message) {
        if (closed.get()) {
            LOG.warn("Incoming message received on connection that was closed");
            return;
        }
        switch (message) {
            case ConnectionMessage.Ping(String requestId) -> send(new ConnectionMessage.Pong(requestId));
            case ConnectionMessage.Pong _ -> {}
            case ConnectionMessage.SessionRequest(String requestId, String agent, String version) -> {
                setUserAgent(new UserAgent(agent, version));
                send(new ConnectionMessage.SessionResponse(requestId, sessionId));
            }
            case ConnectionMessage.AuthenticateRequest(String requestId, String token, String uniqueId) ->
                    authenticate(requestId, token, uniqueId);
        }
    }

    private void authenticate(String requestId, String token, String uniqueId) {
        JsonWebToken jwt;
        try {
            jwt = jwtParser.parse(token);
        } catch (ParseException e) {
            LOG.warn("Unable to parse jwt", e);
            rejectLogin(requestId, "invalid_token", "Invalid access token provided");
            return;
        }

        if (jwt.claim("scp").map(Object::toString).filter(scopes -> scopes.contains("lobby")).isEmpty()) {
            LOG.warn("Token without lobby scope received");
            rejectLogin(requestId, "invalid_scope", "Token does not have permission to login to the lobby server");
            return;
        }

        int playerId = Integer.parseInt(jwt.getSubject());
        if (usePolicyServer) {
            try {
                policyClient.sendVerificationDetails(new PolicyContents(sessionId, playerId, uniqueId));
            } catch (RuntimeException e) {
                LOG.warn("Unable to send policy server verification details", e);
            }
        }

        authenticationLock.lock();
        try {
            if (closed.get()) {
                return;
            }

            if (this.playerId != null) {
                LOG.warn("Player already set for session");
                rejectLogin(requestId, "prev_auth", "Connection previously authenticated");
                return;
            }

            messageBroker.registerSession(playerId, this);
            this.playerId = playerId;
            authenticatedLatch.countDown();
        } finally {
            authenticationLock.unlock();
        }
    }

    private void rejectLogin(String requestId, String reasonKey, String reasonText) {
        send(new ConnectionMessage.LoginFailureResponse(requestId, reasonKey, reasonText));
        closeLater();
    }

    public UserAgent userAgent() {
        return userAgent;
    }

    public @Nullable Integer playerId() {
        return playerId;
    }

    public long sessionId() {
        return sessionId;
    }

    public @Nullable String remoteIp() {
        LobbyConnection connection = this.connection;
        return connection != null ? connection.remoteIp() : null;
    }

    public int numOutboundQueuedMessages() {
        return outgoingExecutor.getQueue().size();
    }

    public int numInboundQueuedMessages() {
        return incomingExecutor.getQueue().size();
    }
}
