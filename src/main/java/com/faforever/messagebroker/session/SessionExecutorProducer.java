package com.faforever.messagebroker.session;

import com.faforever.messagebroker.config.FAFProperties;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Typed;
import jakarta.inject.Qualifier;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/// Produces the single threaded executors used by a [SessionHandler] to process its messages in order.
/// Tasks which cannot be queued are dropped. Tasks dropped while the executor is still running are counted.
@Slf4j
@Singleton
public class SessionExecutorProducer {

    private final AtomicLong executorCount = new AtomicLong();
    private final int maxQueueSize;
    private final SessionMetrics sessionMetrics;

    public SessionExecutorProducer(FAFProperties fafProperties, SessionMetrics sessionMetrics) {
        this.maxQueueSize = fafProperties.maxMessageQueueSize();
        this.sessionMetrics = sessionMetrics;
    }

    @Produces
    @Dependent
    @Inbound
    @Typed(ThreadPoolExecutor.class)
    public ThreadPoolExecutor inboundExecutor() {
        return createExecutor("inbound", sessionMetrics::inboundMessageDropped);
    }

    @Produces
    @Dependent
    @Outbound
    @Typed(ThreadPoolExecutor.class)
    public ThreadPoolExecutor outboundExecutor() {
        return createExecutor("outbound", sessionMetrics::outboundMessageDropped);
    }

    void shutdownInboundExecutor(@Disposes @Inbound ThreadPoolExecutor executor) {
        executor.shutdownNow();
    }

    void shutdownOutboundExecutor(@Disposes @Outbound ThreadPoolExecutor executor) {
        executor.shutdownNow();
    }

    private ThreadPoolExecutor createExecutor(String type, Runnable onMessageDropped) {
        return new ThreadPoolExecutor(0, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>(maxQueueSize),
                                      Thread.ofVirtual()
                                            .name(type + "-" + executorCount.getAndIncrement() + "-", 0)
                                            .factory(),
                                      (_, executor) -> {
                                          if (executor.isShutdown()) {
                                              LOG.info("Dropping {} message queued after session closed", type);
                                          } else {
                                              LOG.warn("Unable to queue {} message due to full capacity", type);
                                              onMessageDropped.run();
                                          }
                                      });
    }

    /// Qualifies the executor for messages received from the client
    @Qualifier
    @Retention(RetentionPolicy.RUNTIME)
    @Target({ElementType.METHOD, ElementType.FIELD, ElementType.PARAMETER, ElementType.TYPE})
    public @interface Inbound {}

    /// Qualifies the executor for messages sent to the client
    @Qualifier
    @Retention(RetentionPolicy.RUNTIME)
    @Target({ElementType.METHOD, ElementType.FIELD, ElementType.PARAMETER, ElementType.TYPE})
    public @interface Outbound {}
}
