package com.faforever.messagebroker.session;

import com.faforever.messagebroker.config.FAFProperties;
import com.faforever.messagebroker.interceptor.cdi.MDCInterceptor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/// Creates the executors used by a [SessionHandler] to process its inbound and outbound messages in order.
@Slf4j
@Singleton
public class SessionExecutorFactory {

    private final int maxQueueSize;
    private final Counter inboundDroppedMessageCounter;
    private final Counter outboundDroppedMessageCounter;

    public SessionExecutorFactory(FAFProperties fafProperties, MeterRegistry meterRegistry) {
        this.maxQueueSize = fafProperties.maxMessageQueueSize();
        this.inboundDroppedMessageCounter = meterRegistry.counter("faf.messages.dropped", "direction", "inbound");
        this.outboundDroppedMessageCounter = meterRegistry.counter("faf.messages.dropped", "direction", "outbound");
    }

    public ThreadPoolExecutor createExecutor(long sessionId, Direction direction,
                                             Supplier<@Nullable Integer> playerIdSupplier) {
        String type = switch (direction) {
            case INBOUND -> "inbound";
            case OUTBOUND -> "outbound";
        };
        Counter counter = switch (direction) {
            case INBOUND -> inboundDroppedMessageCounter;
            case OUTBOUND -> outboundDroppedMessageCounter;
        };
        ThreadFactory threadFactory = Thread.ofVirtual()
                                            .name(sessionId + "-" + type + "-", 0)
                                            .uncaughtExceptionHandler((_, _) -> {})
                                            .factory();
        return new ThreadPoolExecutor(0, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>(maxQueueSize),
                                      threadFactory, (_, executor) -> {
            populateMdc(sessionId, playerIdSupplier);
            if (executor.isShutdown()) {
                LOG.info("Dropping {} message queued after session closed", type);
            } else {
                LOG.warn("Unable to queue {} message due to full capacity", type);
                counter.increment();
            }
            clearMdc();
        }) {
            @Override
            protected void beforeExecute(Thread t, Runnable r) {
                populateMdc(sessionId, playerIdSupplier);
                super.beforeExecute(t, r);
            }

            @Override
            protected void afterExecute(Runnable r, @Nullable Throwable t) {
                super.afterExecute(r, t);
                if (t != null) {
                    LOG.warn("Unable to send {} message", type, t);
                }
                clearMdc();
            }
        };
    }

    private static void populateMdc(long sessionId, Supplier<@Nullable Integer> playerIdSupplier) {
        MDC.put(MDCInterceptor.SESSION_ID, String.valueOf(sessionId));
        Integer playerId = playerIdSupplier.get();
        if (playerId != null) {
            MDC.put(MDCInterceptor.PLAYER_ID, String.valueOf(playerId));
        }
    }

    private static void clearMdc() {
        MDC.remove(MDCInterceptor.SESSION_ID);
        MDC.remove(MDCInterceptor.PLAYER_ID);
    }

    public enum Direction {
        INBOUND, OUTBOUND
    }
}
