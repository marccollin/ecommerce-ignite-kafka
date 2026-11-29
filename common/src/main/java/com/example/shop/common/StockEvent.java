package com.example.shop.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/** Évènement « produit vendu ». eventId sert à l'idempotence (outbox = at-least-once). */
public record StockEvent(String eventId, String sku, int quantity, long occurredAt) {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public String toJson() {
        try {
            return MAPPER.writeValueAsString(this);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    public static StockEvent fromJson(String json) {
        try {
            return MAPPER.readValue(json, StockEvent.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(e);
        }
    }
}
