package com.example.kafka.reactive.services;

import com.example.kafka.reactive.avro.Notification;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;

import java.text.MessageFormat;
import java.util.Collections;

@Service
public class ReactiveKafkaConsumerService {
    private final ReceiverOptions<String, Notification> receiverOptions;

    @Value("${app.kafka.topics.notification-requests}")
    private String notificationRequestsTopic;

    public ReactiveKafkaConsumerService(
            ReceiverOptions<String, Notification> receiverOptions) {
        this.receiverOptions = receiverOptions;
    }

    @PostConstruct
    public void consume() {
        KafkaReceiver.create(receiverOptions.subscription(Collections.singleton(notificationRequestsTopic)))
                .receive()
                .doOnNext(record -> {
                    var notification = (Notification) record.value();
                    var recipientId = notification.getRecipientId();
                    var channel = notification.getChannel();
                    var message = notification.getMessage();

                    System.out.println("===== Receive notification to [Orchestrator] =====");
                    System.out.println(MessageFormat.format("RecipientID: {0}", recipientId));
                    System.out.println(MessageFormat.format("Channel: {0}", channel));
                    System.out.println(MessageFormat.format("Message: {0}", message));

                    record.receiverOffset().acknowledge();
                })
                .subscribe();
    }
}