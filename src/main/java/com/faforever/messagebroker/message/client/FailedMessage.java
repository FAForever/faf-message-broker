package com.faforever.messagebroker.message.client;

import java.util.List;

public record FailedMessage(
        String requestId,
        String message,
        String messageKey,
        List<String> errors
) implements ProtocolMessage.Outgoing {

    public static final String COMMAND = "failed_message";


    @Override
    public String command() {
        return COMMAND;
    }
}
