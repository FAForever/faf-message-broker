package com.faforever.messagebroker.session;

import io.quarkus.test.InjectMock;
import io.quarkus.test.component.QuarkusComponentTest;
import io.quarkus.test.component.TestConfigProperty;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@QuarkusComponentTest
@TestConfigProperty(key = "faf.max-message-queue-size", value = "1")
class SessionExecutorProducerTest {

    @Inject
    SessionExecutorProducer producer;

    @InjectMock
    private SessionMetrics sessionMetrics;

    private final CountDownLatch release = new CountDownLatch(1);
    private ThreadPoolExecutor inboundExecutor;
    private ThreadPoolExecutor outboundExecutor;

    @BeforeEach
    void createExecutors() {
        inboundExecutor = producer.inboundExecutor();
        outboundExecutor = producer.outboundExecutor();
    }

    @AfterEach
    void shutdownExecutors() {
        release.countDown();
        inboundExecutor.shutdownNow();
        outboundExecutor.shutdownNow();
    }

    @Test
    void testInboundMessageDroppedWhenFull() throws InterruptedException {
        fill(inboundExecutor);

        inboundExecutor.execute(() -> {});

        verify(sessionMetrics).inboundMessageDropped();
        verify(sessionMetrics, never()).outboundMessageDropped();
    }

    @Test
    void testOutboundMessageDroppedWhenFull() throws InterruptedException {
        fill(outboundExecutor);

        outboundExecutor.execute(() -> {});

        verify(sessionMetrics).outboundMessageDropped();
        verify(sessionMetrics, never()).inboundMessageDropped();
    }

    @Test
    void testMessageAfterShutdownNotCounted() {
        inboundExecutor.shutdown();

        inboundExecutor.execute(() -> {});

        verify(sessionMetrics, never()).inboundMessageDropped();
    }

    /// Blocks the single worker thread and fills the queue of size one behind it
    private void fill(ThreadPoolExecutor executor) throws InterruptedException {
        CountDownLatch started = new CountDownLatch(1);
        executor.execute(() -> {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
            }
        });
        started.await();
        executor.execute(() -> {});
    }
}
