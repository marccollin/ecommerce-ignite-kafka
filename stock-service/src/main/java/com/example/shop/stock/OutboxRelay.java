package com.example.shop.stock;

import com.example.shop.common.IgniteSupport;
import com.example.shop.common.StockEvent;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.ScanQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.cache.Cache;
import java.util.ArrayList;
import java.util.List;

/**
 * Relais de l'outbox : publie vers Kafka puis supprime l'entrée seulement après l'ack.
 * Un crash entre l'ack et le remove = republication => doublon, absorbé par la déduplication
 * (eventId) du batch. Garantie : « au moins une fois », jamais de perte.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final IgniteCache<String, String> outbox;
    private final KafkaTemplate<String, String> kafka;
    private final String topic;

    public OutboxRelay(Ignite ignite, KafkaTemplate<String, String> kafka,
                       @Value("${shop.topic}") String topic) {
        this.outbox = IgniteSupport.outbox(ignite);
        this.kafka = kafka;
        this.topic = topic;
    }

    @Scheduled(fixedDelayString = "${shop.relay-delay-ms:200}")
    public void relay() {
        // Scan local : chaque nœud relaie les entrées dont il est primaire (pas de doublon inter-nœuds)
        List<Cache.Entry<String, String>> batch = new ArrayList<>();
        try (var cursor = outbox.query(new ScanQuery<String, String>().setLocal(true))) {
            for (var e : cursor) {
                batch.add(e);
                if (batch.size() >= 500) break;
            }
        }
        for (var e : batch) {
            try {
                StockEvent ev = StockEvent.fromJson(e.getValue());
                kafka.send(topic, ev.sku(), e.getValue()).get(); // clé = sku : ordre par produit
                outbox.remove(e.getKey());
            } catch (Exception ex) {
                if (ex instanceof InterruptedException) Thread.currentThread().interrupt();
                log.warn("Publication Kafka échouée pour {}, nouvelle tentative au prochain cycle", e.getKey(), ex);
                return;
            }
        }
    }
}
