package com.example.kafka.reactive.controllers;

import com.example.kafka.reactive.models.NotificationModel;
import com.example.kafka.reactive.services.ReactiveKafkaProducerService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/api/v1/notifications")
public class NotificationController {
    private final ReactiveKafkaProducerService producer;

    public NotificationController(ReactiveKafkaProducerService producer) {
        this.producer = producer;
    }

    @PostMapping
    public Mono<String> sendNotification(@RequestBody NotificationModel notification) {
        return producer.produce(notification)
                .then(Mono.just("Notification sent successfully"));
    }
}