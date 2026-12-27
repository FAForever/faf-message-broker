package com.faforever.messagebroker.interceptor.message.util;

import io.smallrye.reactive.messaging.OutgoingInterceptor;
import io.smallrye.reactive.messaging.rabbitmq.OutgoingRabbitMQMetadata;
import lombok.RequiredArgsConstructor;
import org.eclipse.microprofile.reactive.messaging.Message;

import java.time.Duration;

@RequiredArgsConstructor
public class ExpirationRabbitMQOutgoingInterceptor implements OutgoingInterceptor {

    private final Duration expiration;

    @Override
    public void onMessageAck(Message<?> message) {

    }

    @Override
    public void onMessageNack(Message<?> message, Throwable failure) {

    }

    @Override
    public Message<?> beforeMessageSend(Message<?> message) {
        OutgoingRabbitMQMetadata newMetadata = message.getMetadata(OutgoingRabbitMQMetadata.class)
                                                      .map(OutgoingRabbitMQMetadata::from)
                                                      .orElseGet(OutgoingRabbitMQMetadata::builder)
                                                      .withExpiration(String.valueOf(expiration.toMillis()))
                                                      .build();
        return message.addMetadata(newMetadata);
    }
}
