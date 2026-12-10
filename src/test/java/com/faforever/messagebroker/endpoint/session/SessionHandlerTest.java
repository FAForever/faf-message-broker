package com.faforever.messagebroker.endpoint.session;

import com.faforever.messagebroker.config.FAFProperties;
import com.faforever.messagebroker.message.MessageBroker;
import com.faforever.messagebroker.message.client.ConnectionMessage;
import com.faforever.messagebroker.message.client.PassthroughMessage;
import com.faforever.messagebroker.message.client.ProtocolMessage;
import com.faforever.messagebroker.message.service.InboundPassthroughMessage;
import com.faforever.messagebroker.policy.PolicyClient;
import com.faforever.messagebroker.policy.PolicyContents;
import com.faforever.messagebroker.session.LobbyConnection;
import com.faforever.messagebroker.session.SessionExecutorFactory;
import com.faforever.messagebroker.session.SessionHandler;
import com.faforever.messagebroker.session.UserAgent;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.quarkus.test.InjectMock;
import io.quarkus.test.component.QuarkusComponentTest;
import io.quarkus.test.component.TestConfigProperty;
import io.smallrye.jwt.auth.principal.JWTParser;
import io.smallrye.jwt.auth.principal.ParseException;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.jwt.JsonWebToken;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@Timeout(5)
@QuarkusComponentTest
class SessionHandlerTest {

    @Inject
    SessionHandler sessionHandler;

    @Inject
    TestSessionExecutorFactory executorFactory;

    @InjectMock
    private MessageBroker messageBroker;

    @InjectMock
    private PolicyClient policyClient;

    @InjectMock
    private JWTParser jwtParser;

    private final TestLobbyConnection connection = new TestLobbyConnection();

    @BeforeEach
    void setConnection() {
        sessionHandler.setConnection(connection);
    }

    @AfterEach
    @Timeout(1)
    void close() {
        sessionHandler.close();
    }

    @Test
    void testUnauthenticatedClientMessage() throws Exception {
        PassthroughMessage message = createPassthroughMessage();

        sessionHandler.accept(message);
        // The message is now being processed and is blocked waiting for authentication
        executorFactory.inbound().awaitTaskStarted();
        verifyNoInteractions(messageBroker);

        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        sessionHandler.accept(new ConnectionMessage.AuthenticateRequest("", "", ""));
        executorFactory.inbound().awaitTaskCompleted();
        verify(messageBroker).handleInboundMessage(
                new InboundPassthroughMessage(sessionHandler.sessionId(), playerId, message));
    }

    @Test
    void testUnauthenticatedPlayerId() {
        assertNull(sessionHandler.playerId());
    }

    @Test
    void testPing() throws Exception {
        sessionHandler.accept(new ConnectionMessage.Ping(""));
        assertEquals(new ConnectionMessage.Pong(""), connection.waitForNextMessage());
    }

    @Test
    void testPong() throws Exception {
        sessionHandler.accept(new ConnectionMessage.Pong(""));
        sessionHandler.close();
        connection.waitUntilClosed();
        assertEquals(0, connection.getNumMessagesSent());
    }

    @Test
    void testSessionRequest() throws Exception {
        UserAgent userAgent = new UserAgent("userAgent", "1.0");
        sessionHandler.accept(new ConnectionMessage.SessionRequest("", userAgent.agent(), userAgent.version()));
        assertEquals(new ConnectionMessage.SessionResponse("", sessionHandler.sessionId()),
                     connection.waitForNextMessage());
        assertThat(sessionHandler.userAgent(), equalTo(userAgent));
    }

    @Test
    void testDuplicateSessionRequest() {
        UserAgent userAgent = new UserAgent("userAgent", "1.0");
        ConnectionMessage.SessionRequest message = new ConnectionMessage.SessionRequest("", userAgent.agent(),
                                                                                        userAgent.version());
        sessionHandler.accept(message);
        assertDoesNotThrow(() -> sessionHandler.accept(message));
    }

    @Test
    @TestConfigProperty(key = "faf.use-policy-server", value = "true")
    void testAuthenticateRequest() throws ParseException {
        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        sessionHandler.accept(new ConnectionMessage.AuthenticateRequest("", "", ""));

        assertEquals(playerId, sessionHandler.playerId());
        verify(policyClient).sendVerificationDetails(new PolicyContents(sessionHandler.sessionId(), playerId, ""));
        verify(messageBroker).registerSession(playerId, sessionHandler);
    }

    @Test
    void testAuthenticateRequestNoPolicyServer() throws ParseException {
        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        sessionHandler.accept(new ConnectionMessage.AuthenticateRequest("", "", ""));

        assertEquals(playerId, sessionHandler.playerId());
        verifyNoInteractions(policyClient);
        verify(messageBroker).registerSession(playerId, sessionHandler);
    }

    @Test
    void testAuthenticationSendsQueuedMessages() throws Exception {
        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        PassthroughMessage passthroughMessage = createPassthroughMessage();
        sessionHandler.send(passthroughMessage);

        sessionHandler.accept(new ConnectionMessage.AuthenticateRequest("", "", ""));

        assertEquals(playerId, sessionHandler.playerId());
        verifyNoInteractions(policyClient);
        verify(messageBroker).registerSession(playerId, sessionHandler);
        assertEquals(passthroughMessage, connection.waitForNextMessage());
    }

    @Test
    void testDuplicateAuthenticateRequest() throws Exception {
        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        ConnectionMessage.AuthenticateRequest message = new ConnectionMessage.AuthenticateRequest("", "", "");
        sessionHandler.accept(message);
        sessionHandler.accept(message);
        assertEquals(new ConnectionMessage.LoginFailureResponse("", "Connection previously authenticated"),
                     connection.waitForNextMessage());
        connection.waitUntilClosed();
    }

    @Test
    void testAuthenticateRequestBadToken() throws Exception {
        when(jwtParser.parse("")).thenThrow(new ParseException(""));

        ConnectionMessage.AuthenticateRequest message = new ConnectionMessage.AuthenticateRequest("", "", "");
        sessionHandler.accept(message);
        assertEquals(new ConnectionMessage.LoginFailureResponse("", "Invalid access token provided"),
                     connection.waitForNextMessage());
        connection.waitUntilClosed();
    }

    @Test
    void testAuthenticateRequestNoLobbyScope() throws Exception {
        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        ConnectionMessage.AuthenticateRequest message = new ConnectionMessage.AuthenticateRequest("", "", "");
        sessionHandler.accept(message);
        assertEquals(new ConnectionMessage.LoginFailureResponse("",
                                                                "Token does not have permission to login to the lobby server"),
                     connection.waitForNextMessage());
        connection.waitUntilClosed();
    }

    @Test
    void testTrustedMessageAuthenticated() throws Exception {
        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        sessionHandler.accept(new ConnectionMessage.AuthenticateRequest("", "", ""));

        PassthroughMessage message = createPassthroughMessage();
        sessionHandler.accept(message);
        executorFactory.inbound().awaitTaskCompleted();
        verify(messageBroker).handleInboundMessage(
                new InboundPassthroughMessage(sessionHandler.sessionId(), playerId, message));
    }

    @Test
    void testKickMessageCloses() throws Exception {
        sessionHandler.send(createPassthroughMessage(Map.of("command", new StringNode("notice"),
                                                            "style", new StringNode("kick"))));

        connection.waitUntilClosed();
    }

    @Test
    void testCloseBeforeAuth() throws Exception {
        sessionHandler.close();

        connection.waitUntilClosed();
        verify(messageBroker, never()).unregisterSession(anyInt(), any(SessionHandler.class));
    }

    @Test
    void testCloseAfterAuth() throws Exception {
        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        sessionHandler.accept(new ConnectionMessage.AuthenticateRequest("", "", ""));

        sessionHandler.close();

        connection.waitUntilClosed();
        verify(messageBroker).unregisterSession(playerId, sessionHandler);
    }

    @Test
    void testNoSendAfterClose() throws Exception {
        sessionHandler.close();

        sessionHandler.send(createPassthroughMessage());

        connection.waitUntilClosed();
        assertEquals(0, connection.getNumMessagesSent());
        assertEquals(0, sessionHandler.numOutboundQueuedMessages());
    }

    @Test
    void testNoAcceptAfterClose() throws Exception {
        sessionHandler.close();

        sessionHandler.accept(createPassthroughMessage());

        connection.waitUntilClosed();
        verifyNoInteractions(messageBroker);
        assertEquals(0, sessionHandler.numInboundQueuedMessages());
    }

    @Test
    void testCloseSendsRemainingOutboundMessages() throws Exception {
        ExecutorControl outbound = executorFactory.outbound();
        outbound.pause();

        ConnectionMessage.Pong message = new ConnectionMessage.Pong("");
        sessionHandler.send(message);
        sessionHandler.send(message);

        Thread.startVirtualThread(sessionHandler::close);
        outbound.awaitShutdownRequest();
        assertEquals(0, connection.getNumMessagesSent());

        outbound.resume();

        assertEquals(message, connection.waitForNextMessage());
        assertEquals(message, connection.waitForNextMessage());

        connection.waitUntilClosed();
    }

    @Test
    void testCloseAfterAuthSendsRemainingInboundMessages() throws Exception {
        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        sessionHandler.accept(new ConnectionMessage.AuthenticateRequest("", "", ""));

        ExecutorControl inbound = executorFactory.inbound();
        inbound.pause();

        PassthroughMessage message = createPassthroughMessage();
        sessionHandler.accept(message);
        sessionHandler.accept(message);

        Thread.startVirtualThread(sessionHandler::close);
        inbound.awaitShutdownRequest();
        verify(messageBroker, never()).handleInboundMessage(any(InboundPassthroughMessage.class));

        inbound.resume();

        connection.waitUntilClosed();
        verify(messageBroker, times(2)).handleInboundMessage(
                new InboundPassthroughMessage(sessionHandler.sessionId(), playerId, message));
    }

    @Test
    void testCloseBeforeAuthDoesNotSendRemainingInboundMessages() throws Exception {
        PassthroughMessage message = createPassthroughMessage();
        sessionHandler.accept(message);
        sessionHandler.accept(message);

        sessionHandler.close();

        verifyNoInteractions(messageBroker);
        connection.waitUntilClosed();
    }

    @Test
    @TestConfigProperty(key = "faf.max-message-queue-size", value = "1")
    void testMessagesDroppedAfterQueueLimit() throws Exception {
        ExecutorControl outbound = executorFactory.outbound();
        outbound.pause();

        ConnectionMessage.Pong outboundMessage = new ConnectionMessage.Pong("");
        sessionHandler.send(outboundMessage);
        outbound.awaitTaskStarted();
        assertEquals(0, sessionHandler.numOutboundQueuedMessages());

        sessionHandler.send(outboundMessage);
        sessionHandler.send(outboundMessage);

        assertEquals(1, sessionHandler.numOutboundQueuedMessages());
        assertEquals(1, outbound.rejectedCount());

        ExecutorControl inbound = executorFactory.inbound();
        inbound.pause();

        PassthroughMessage inboundMessage = createPassthroughMessage();
        sessionHandler.accept(inboundMessage);
        inbound.awaitTaskStarted();
        assertEquals(0, sessionHandler.numInboundQueuedMessages());

        sessionHandler.accept(inboundMessage);
        sessionHandler.accept(inboundMessage);

        assertEquals(1, sessionHandler.numInboundQueuedMessages());
        assertEquals(1, inbound.rejectedCount());

        outbound.resume();
        inbound.resume();
    }

    @Test
    void testDuplicateConnection() {
        assertThrows(IllegalStateException.class, () -> sessionHandler.setConnection(connection));
    }

    private PassthroughMessage createPassthroughMessage() {
        return createPassthroughMessage(Map.of("command", new StringNode("test")));
    }

    private PassthroughMessage createPassthroughMessage(Map<String, ? extends JsonNode> properties) {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.setAll(properties);
        return PassthroughMessage.of(node);
    }

    @ApplicationScoped
    static class TestMeterRegistry extends SimpleMeterRegistry {}

    /// Replaces the production executors with ones that tests can pause and observe, so that tests
    /// synchronize on executor state rather than relying on timing.
    @Singleton
    @Alternative
    @Priority(1)
    static class TestSessionExecutorFactory extends SessionExecutorFactory {

        private final int maxQueueSize;
        private final ExecutorControl inbound = new ExecutorControl();
        private final ExecutorControl outbound = new ExecutorControl();

        TestSessionExecutorFactory(FAFProperties fafProperties, MeterRegistry meterRegistry) {
            super(fafProperties, meterRegistry);
            this.maxQueueSize = fafProperties.maxMessageQueueSize();
        }

        @Override
        public ThreadPoolExecutor createExecutor(long sessionId, SessionExecutorFactory.Direction direction,
                                                 Supplier<@Nullable Integer> playerIdSupplier) {
            ExecutorControl control = switch (direction) {
                case INBOUND -> inbound;
                case OUTBOUND -> outbound;
            };
            return new ThreadPoolExecutor(0, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>(maxQueueSize),
                                          Thread.ofVirtual().factory(), (_, _) -> control.rejected.increment()) {
                @Override
                protected void beforeExecute(Thread t, Runnable r) {
                    super.beforeExecute(t, r);
                    control.started.release();
                    try {
                        control.gate.await();
                    } catch (InterruptedException _) {
                        Thread.currentThread().interrupt();
                    }
                }

                @Override
                protected void afterExecute(Runnable r, @Nullable Throwable t) {
                    super.afterExecute(r, t);
                    control.completed.release();
                }

                @Override
                public void shutdown() {
                    super.shutdown();
                    control.shutdownRequest.countDown();
                }
            };
        }

        ExecutorControl inbound() {
            return inbound;
        }

        ExecutorControl outbound() {
            return outbound;
        }
    }

    /// Lets tests control and observe the executor created for one direction of the session
    private static class ExecutorControl {

        private final Semaphore started = new Semaphore(0);
        private final Semaphore completed = new Semaphore(0);
        private final CountDownLatch shutdownRequest = new CountDownLatch(1);
        private final LongAdder rejected = new LongAdder();
        private volatile CountDownLatch gate = new CountDownLatch(0);

        /// Holds tasks after they have been taken from the queue but before they run
        private void pause() {
            if (gate.getCount() == 0) {
                gate = new CountDownLatch(1);
            }
        }

        private void resume() {
            gate.countDown();
        }

        /// Waits until a task has been taken from the queue and has begun executing
        private void awaitTaskStarted() throws InterruptedException {
            started.acquire();
        }

        /// Waits until a task has finished executing
        private void awaitTaskCompleted() throws InterruptedException {
            completed.acquire();
        }

        /// Waits until shutdown has been requested
        private void awaitShutdownRequest() throws InterruptedException {
            shutdownRequest.await();
        }

        private int rejectedCount() {
            return rejected.intValue();
        }
    }

    private static class TestLobbyConnection implements LobbyConnection {
        private final BlockingQueue<ProtocolMessage.Outgoing> sentMessages = new ArrayBlockingQueue<>(10);
        private final LongAdder sentMessageCount = new LongAdder();

        private final CompletableFuture<@Nullable Void> closed = new CompletableFuture<>();

        private ProtocolMessage.Outgoing waitForNextMessage() throws InterruptedException {
            return sentMessages.take();
        }

        private int getNumMessagesSent() {
            return sentMessageCount.intValue();
        }

        private void waitUntilClosed() throws ExecutionException, InterruptedException {
            closed.get();
        }

        @Override
        public void send(ProtocolMessage.Outgoing message) {
            sentMessages.add(message);
            sentMessageCount.increment();
        }

        @Override
        public void close() {
            closed.complete(null);
        }

        @Override
        public String remoteIp() {
            return "127.0.0.1";
        }
    }
}
