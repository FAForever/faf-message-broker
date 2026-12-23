package com.faforever.messagebroker.message;

import com.faforever.messagebroker.session.SessionHandler;
import com.faforever.messagebroker.session.UserAgent;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import jakarta.enterprise.context.ApplicationScoped;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ToIntFunction;
import java.util.stream.Collectors;

@ApplicationScoped
public class MessageMetrics {

    private final MeterRegistry meterRegistry;
    private final MultiGauge userAgentMultiGauge;

    MessageMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.userAgentMultiGauge = MultiGauge.builder("faf.user.agents").register(meterRegistry);
    }

    /// The gauges only hold weak references to the maps, so the caller must keep them alive.
    void monitor(Map<Long, SessionHandler> sessions, Map<Integer, ?> players, Map<?, ?> schemas) {
        meterRegistry.gaugeMapSize("faf.sessions", Set.of(), sessions);
        meterRegistry.gaugeMapSize("faf.players", Set.of(), players);
        meterRegistry.gaugeMapSize("faf.schemas", Set.of(), schemas);
        queuedMessagesGauge(sessions, "outbound", SessionHandler::numOutboundQueuedMessages);
        queuedMessagesGauge(sessions, "inbound", SessionHandler::numInboundQueuedMessages);
    }

    private void queuedMessagesGauge(Map<Long, SessionHandler> sessions, String direction,
                                     ToIntFunction<SessionHandler> queuedMessages) {
        meterRegistry.gauge("faf.messages.queued", Tags.of("direction", direction), sessions,
                            sessionMap -> sessionMap.values().stream().mapToInt(queuedMessages).sum());
    }

    void updateUserAgents(Collection<SessionHandler> sessions) {
        List<MultiGauge.Row<Number>> rows = sessions.stream()
                                                    .map(SessionHandler::userAgent)
                                                    .collect(Collectors.groupingBy(Function.identity(),
                                                                                   Collectors.counting()))
                                                    .entrySet()
                                                    .stream()
                                                    .map(entry -> {
                                                        UserAgent userAgent = entry.getKey();
                                                        String agent = userAgent.agent() == null ?
                                                                       "unknown" :
                                                                       userAgent.agent();
                                                        String version = userAgent.version() == null ?
                                                                         "unknown" :
                                                                         userAgent.version();
                                                        return MultiGauge.Row.of(
                                                                Tags.of("user_agent", agent, "version", version),
                                                                entry.getValue());
                                                    })
                                                    .toList();
        userAgentMultiGauge.register(rows, true);
    }
}
