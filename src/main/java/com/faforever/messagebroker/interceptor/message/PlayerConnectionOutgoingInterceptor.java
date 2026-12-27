package com.faforever.messagebroker.interceptor.message;

import com.faforever.messagebroker.config.FAFProperties;
import com.faforever.messagebroker.interceptor.message.util.CompundRabbitMQOutgoingInterceptor;
import com.faforever.messagebroker.interceptor.message.util.ExpirationRabbitMQOutgoingInterceptor;
import com.faforever.messagebroker.interceptor.message.util.PersistentRabbitMQOutgoingInterceptor;
import io.smallrye.common.annotation.Identifier;
import jakarta.inject.Singleton;

import java.util.List;

@Singleton
@Identifier("player-connection")
public class PlayerConnectionOutgoingInterceptor extends CompundRabbitMQOutgoingInterceptor {

    public PlayerConnectionOutgoingInterceptor(FAFProperties fafProperties) {
        super(List.of(new PersistentRabbitMQOutgoingInterceptor(), new ExpirationRabbitMQOutgoingInterceptor(fafProperties.playerSessionStatusRefreshPeriod())));
    }

}
