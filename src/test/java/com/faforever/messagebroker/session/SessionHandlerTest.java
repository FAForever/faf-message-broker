package com.faforever.messagebroker.session;

import com.faforever.messagebroker.config.FAFProperties;
import com.faforever.messagebroker.message.MessageBroker;
import com.faforever.messagebroker.message.client.ConnectionMessage;
import com.faforever.messagebroker.message.client.PassthroughMessage;
import com.faforever.messagebroker.message.client.ProtocolMessage;
import com.faforever.messagebroker.message.service.InboundPassthroughMessage;
import com.faforever.messagebroker.policy.PolicyClient;
import com.faforever.messagebroker.policy.PolicyContents;
import com.faforever.messagebroker.session.SessionExecutorProducer.Inbound;
import com.faforever.messagebroker.session.SessionExecutorProducer.Outbound;
import io.micrometer.core.instrument.LongTaskTimer;
import io.quarkus.test.InjectMock;
import io.quarkus.test.component.QuarkusComponentTest;
import io.quarkus.test.component.TestConfigProperty;
import io.smallrye.jwt.auth.principal.JWTParser;
import io.smallrye.jwt.auth.principal.ParseException;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Produces;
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

import java.time.Duration;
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

@QuarkusComponentTest
class SessionHandlerTest {

    @Inject
    SessionHandler sessionHandler;

    @Inject
    TestSessionExecutorProducer executors;

    @InjectMock
    private MessageBroker messageBroker;

    @InjectMock
    private PolicyClient policyClient;

    @InjectMock
    private JWTParser jwtParser;

    @InjectMock
    private SessionMetrics sessionMetrics;

    private final TestLobbyConnection connection = new TestLobbyConnection();
    private final LongTaskTimer.Sample connectionSample = mock();

    @BeforeEach
    void setConnection() {
        when(sessionMetrics.connectionStarted()).thenReturn(connectionSample);
        sessionHandler.setConnection(connection);
    }

    @AfterEach
    @Timeout(1)
    void close() {
        sessionHandler.close();
    }

    @Test
    void testConnectionTimed() throws Exception {
        verify(sessionMetrics).connectionStarted();
        verify(connectionSample, never()).stop();

        sessionHandler.close();

        connection.waitUntilClosed();
        verify(connectionSample).stop();
    }

    @Test
    void testOutboundSendTimed() throws Exception {
        sessionHandler.send(new ConnectionMessage.Pong(""));

        executors.outbound().awaitTaskCompleted();
        verify(sessionMetrics).recordOutboundSend(any(Duration.class));
    }

    @Test
    void testUnauthenticatedClientMessage() throws Exception {
        PassthroughMessage message = createPassthroughMessage();

        sessionHandler.accept(message);
        // The message is now being processed and is blocked waiting for authentication
        executors.inbound().awaitTaskStarted();
        verifyNoInteractions(messageBroker);

        int playerId = 1;
        JsonWebToken jsonWebToken = mock();
        when(jsonWebToken.getSubject()).thenReturn(Integer.toString(playerId));
        when(jsonWebToken.claim("scp")).thenReturn(Optional.of("lobby"));
        when(jwtParser.parse("")).thenReturn(jsonWebToken);

        sessionHandler.accept(new ConnectionMessage.AuthenticateRequest("", "", ""));
        executors.inbound().awaitTaskCompleted();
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
        assertEquals(new ConnectionMessage.LoginFailureResponse("", "prev_auth", "Connection previously authenticated"),
                     connection.waitForNextMessage());
        connection.waitUntilClosed();
    }

    @Test
    void testAuthenticateRequestBadToken() throws Exception {
        when(jwtParser.parse("")).thenThrow(new ParseException(""));

        ConnectionMessage.AuthenticateRequest message = new ConnectionMessage.AuthenticateRequest("", "", "");
        sessionHandler.accept(message);
        assertEquals(new ConnectionMessage.LoginFailureResponse("", "invalid_token", "Invalid access token provided"),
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
        assertEquals(new ConnectionMessage.LoginFailureResponse("", "invalid_scope",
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
        executors.inbound().awaitTaskCompleted();
        verify(messageBroker).handleInboundMessage(
                new InboundPassthroughMessage(sessionHandler.sessionId(), playerId, message));
        verify(sessionMetrics).recordInboundSend(any(Duration.class));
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
        executors.outbound().pause();

        ConnectionMessage.Pong message = new ConnectionMessage.Pong("");
        sessionHandler.send(message);
        sessionHandler.send(message);

        Thread.startVirtualThread(sessionHandler::close);
        executors.outbound().awaitShutdownRequest();
        assertEquals(0, connection.getNumMessagesSent());

        executors.outbound().resume();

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

        executors.inbound().pause();

        PassthroughMessage message = createPassthroughMessage();
        sessionHandler.accept(message);
        sessionHandler.accept(message);

        Thread.startVirtualThread(sessionHandler::close);
        executors.inbound().awaitShutdownRequest();
        verify(messageBroker, never()).handleInboundMessage(any(InboundPassthroughMessage.class));

        executors.inbound().resume();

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

    /// Replaces the production session executors with ones that tests can pause and observe, so that tests
    /// synchronize on executor state rather than relying on timing.
    @Singleton
    static class TestSessionExecutorProducer {

        private final ExecutorControl inbound = new ExecutorControl();
        private final ExecutorControl outbound = new ExecutorControl();

        @Produces
        @Dependent
        @Inbound
        ThreadPoolExecutor inboundExecutor(FAFProperties fafProperties) {
            return inbound.createExecutor(fafProperties.maxMessageQueueSize());
        }

        @Produces
        @Dependent
        @Outbound
        ThreadPoolExecutor outboundExecutor(FAFProperties fafProperties) {
            return outbound.createExecutor(fafProperties.maxMessageQueueSize());
        }

        ExecutorControl inbound() {
            return inbound;
        }

        ExecutorControl outbound() {
            return outbound;
        }
    }

    static class ExecutorControl {

        private final Semaphore started = new Semaphore(0);
        private final Semaphore completed = new Semaphore(0);
        private final CountDownLatch shutdownRequest = new CountDownLatch(1);
        private volatile CountDownLatch gate = new CountDownLatch(0);

        private ThreadPoolExecutor createExecutor(int queueSize) {
            return new ThreadPoolExecutor(0, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>(queueSize),
                                          Thread.ofVirtual().factory(), new ThreadPoolExecutor.DiscardPolicy()) {
                @Override
                protected void beforeExecute(Thread t, Runnable r) {
                    super.beforeExecute(t, r);
                    started.release();
                    try {
                        gate.await();
                    } catch (InterruptedException _) {
                        Thread.currentThread().interrupt();
                    }
                }

                @Override
                protected void afterExecute(Runnable r, @Nullable Throwable t) {
                    super.afterExecute(r, t);
                    completed.release();
                }

                @Override
                public void shutdown() {
                    super.shutdown();
                    shutdownRequest.countDown();
                }
            };
        }

        /// Holds tasks after they have been taken from the queue but before they run
        void pause() {
            if (gate.getCount() == 0) {
                gate = new CountDownLatch(1);
            }
        }

        void resume() {
            gate.countDown();
        }

        void awaitTaskStarted() throws InterruptedException {
            started.acquire();
        }

        void awaitTaskCompleted() throws InterruptedException {
            completed.acquire();
        }

        void awaitShutdownRequest() throws InterruptedException {
            shutdownRequest.await();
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
