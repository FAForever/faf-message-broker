package com.faforever.messagebroker.config;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.time.Duration;

@ConfigMapping(prefix = "faf")
public interface FAFProperties {

    @WithDefault("false")
    boolean usePolicyServer();

    @WithDefault("1m")
    Duration playerSessionStatusRefreshPeriod();

    default Duration playerSessionStatusExpiry() {
        return playerSessionStatusRefreshPeriod().multipliedBy(5);
    }

    @WithDefault("X-Real-IP")
    String realIpHeader();

    @WithDefault("false")
    boolean publishUnknownMessages();

    @WithDefault("legacy")
    String unknownMessageRoute();

    @WithDefault("100")
    int maxMessageQueueSize();

}
