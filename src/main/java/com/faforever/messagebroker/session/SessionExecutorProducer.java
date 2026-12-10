package com.faforever.messagebroker.session;

import com.faforever.messagebroker.config.FAFProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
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
    private final Counter inboundDroppedMessageCounter;
    private final Counter outboundDroppedMessageCounter;

    public SessionExecutorProducer(FAFProperties fafProperties, MeterRegistry meterRegistry) {
        this.maxQueueSize = fafProperties.maxMessageQueueSize();
        this.inboundDroppedMessageCounter = meterRegistry.counter("faf.messages.dropped", "direction", "inbound");
        this.outboundDroppedMessageCounter = meterRegistry.counter("faf.messages.dropped", "direction", "outbound");
    }

    @Produces
    @Dependent
    @Inbound
    @Typed(ThreadPoolExecutor.class)
    public ThreadPoolExecutor inboundExecutor() {
        return createExecutor("inbound", inboundDroppedMessageCounter);
    }

    @Produces
    @Dependent
    @Outbound
    @Typed(ThreadPoolExecutor.class)
    public ThreadPoolExecutor outboundExecutor() {
        return createExecutor("outbound", outboundDroppedMessageCounter);
    }

    void shutdownInboundExecutor(@Disposes @Inbound ThreadPoolExecutor executor) {
        executor.shutdownNow();
    }

    void shutdownOutboundExecutor(@Disposes @Outbound ThreadPoolExecutor executor) {
        executor.shutdownNow();
    }

    private ThreadPoolExecutor createExecutor(String type, Counter droppedMessageCounter) {
        return new ThreadPoolExecutor(0, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>(maxQueueSize),
                                      Thread.ofVirtual()
                                            .name(type + "-" + executorCount.getAndIncrement() + "-", 0)
                                            .factory(),
                                      (_, executor) -> {
                                          if (executor.isShutdown()) {
                                              LOG.info("Dropping {} message queued after session closed", type);
                                          } else {
                                              LOG.warn("Unable to queue {} message due to full capacity", type);
                                              droppedMessageCounter.increment();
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
