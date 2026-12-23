package com.faforever.messagebroker.session;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.LongTaskTimer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.enterprise.context.ApplicationScoped;

import java.time.Duration;

@ApplicationScoped
public class SessionMetrics {

    private final LongTaskTimer connectionTimer;
    private final Timer outboundSendTimer;
    private final Timer inboundSendTimer;
    private final Counter inboundDroppedMessageCounter;
    private final Counter outboundDroppedMessageCounter;

    SessionMetrics(MeterRegistry meterRegistry) {
        this.connectionTimer = LongTaskTimer.builder("faf.connections")
                                            .minimumExpectedValue(Duration.ofMillis(100))
                                            .maximumExpectedValue(Duration.ofHours(1))
                                            .publishPercentileHistogram()
                                            .register(meterRegistry);
        this.outboundSendTimer = sendTimer(meterRegistry, "outbound");
        this.inboundSendTimer = sendTimer(meterRegistry, "inbound");
        this.inboundDroppedMessageCounter = meterRegistry.counter("faf.messages.dropped", "direction", "inbound");
        this.outboundDroppedMessageCounter = meterRegistry.counter("faf.messages.dropped", "direction", "outbound");
    }

    private static Timer sendTimer(MeterRegistry meterRegistry, String direction) {
        return Timer.builder("faf.send")
                    .tag("direction", direction)
                    .publishPercentileHistogram()
                    .register(meterRegistry);
    }

    LongTaskTimer.Sample connectionStarted() {
        return connectionTimer.start();
    }

    void recordOutboundSend(Duration duration) {
        outboundSendTimer.record(duration);
    }

    void recordInboundSend(Duration duration) {
        inboundSendTimer.record(duration);
    }

    void inboundMessageDropped() {
        inboundDroppedMessageCounter.increment();
    }

    void outboundMessageDropped() {
        outboundDroppedMessageCounter.increment();
    }
}
