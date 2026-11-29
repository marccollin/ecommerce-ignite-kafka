package com.example.shop.common;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Lit les évènements d'un topic à partir d'offsets connus jusqu'à la fin (figée au démarrage).
 * Partagé par le batch quotidien et par le loader (reprise après panne).
 */
public final class EventReader {

    public record Result(List<StockEvent> events, Map<Integer, Long> nextOffsets) {}

    private EventReader() {}

    /** @param startOffsets partition -> prochain offset à lire (absent = depuis le début) */
    public static Result readToEnd(String bootstrap, String topic, Map<Integer, Long> startOffsets) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // offsets gérés en BD
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (PartitionInfo p : consumer.partitionsFor(topic)) {
                partitions.add(new TopicPartition(topic, p.partition()));
            }
            consumer.assign(partitions);
            Map<TopicPartition, Long> beginning = consumer.beginningOffsets(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);

            Map<Integer, Long> next = new HashMap<>();
            for (TopicPartition tp : partitions) {
                // Si la rétention a purgé des messages, on repart du plus ancien disponible
                long start = Math.max(startOffsets.getOrDefault(tp.partition(), 0L), beginning.get(tp));
                consumer.seek(tp, start);
                next.put(tp.partition(), Math.min(start, end.get(tp)));
            }

            List<StockEvent> events = new ArrayList<>();
            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofSeconds(1))) {
                    TopicPartition tp = new TopicPartition(r.topic(), r.partition());
                    if (r.offset() >= end.get(tp)) continue;
                    events.add(StockEvent.fromJson(r.value()));
                    next.put(r.partition(), r.offset() + 1);
                }
            }
            for (TopicPartition tp : partitions) {
                next.put(tp.partition(), Math.max(next.get(tp.partition()), end.get(tp)));
            }
            return new Result(events, next);
        }
    }
}
