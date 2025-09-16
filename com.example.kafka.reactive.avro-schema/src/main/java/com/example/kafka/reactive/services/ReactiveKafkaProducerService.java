package com.example.kafka.reactive.services;

import com.example.kafka.reactive.avro.Notification;
import com.example.kafka.reactive.models.NotificationModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;

import java.text.MessageFormat;

@Service
public class ReactiveKafkaProducerService {
    private final KafkaSender<String, Notification> kafkaSender;

    @Value("${app.kafka.topics.notification-requests}")
    private String notificationRequestsTopic;

    public ReactiveKafkaProducerService(KafkaSender<String, Notification> kafkaSender) {
        this.kafkaSender = kafkaSender;
    }

    public Mono<Void> produce(NotificationModel notification) {
        String topic = notificationRequestsTopic;

        Notification newNotification = Notification.newBuilder()
                .setRecipientId(notification.getRecipientId())
                .setChannel(notification.getChannel())
                .setMessage(notification.getMessage())
                .build();

        String key = null; // or e.g. notification.getId()
        String correlationMetadata = "corr-" + System.nanoTime();

        System.out.println("===== Send notification to [Orchestrator] =====");
        System.out.println(MessageFormat.format("Topic: {0}", topic));
        System.out.println(MessageFormat.format("RecipientID: {0}", notification.getRecipientId()));
        System.out.println(MessageFormat.format("Message: {0}", notification.getMessage()));

        SenderRecord<String, Notification, String> notificationRecord =
                SenderRecord.<String, Notification, String>create(
                        notificationRequestsTopic, null, null, key, newNotification, correlationMetadata
                );

        return kafkaSender.send(
                Mono.just(notificationRecord)
        ).then();
    }
}