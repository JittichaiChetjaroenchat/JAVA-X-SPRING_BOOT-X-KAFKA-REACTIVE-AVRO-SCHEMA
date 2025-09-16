package com.example.kafka.reactive.models;

import lombok.Data;

@Data
public class NotificationModel {
    private String recipientId;
    private String channel;
    private String message;
}