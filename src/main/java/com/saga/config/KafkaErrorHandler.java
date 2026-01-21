package com.saga.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.listener.ConsumerAwareListenerErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class KafkaErrorHandler implements ConsumerAwareListenerErrorHandler {

    @Override
    public Object handleError(Message<?> message, ListenerExecutionFailedException exception,
                              org.apache.kafka.clients.consumer.Consumer<?, ?> consumer) {
        log.error("Error processing message: {}", message, exception);
        return null;
    }

    @Override
    public Object handleError(Message<?> message, ListenerExecutionFailedException exception) {
        log.error("Error processing message: {}", message, exception);
        return null;
    }
}
