package com.example.shop.batch;

import com.example.shop.common.EventReader;
import com.example.shop.common.StockEvent;
import com.example.shop.persistence.KafkaOffset;
import com.example.shop.persistence.KafkaOffsetRepository;
import com.example.shop.persistence.ProductStockRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Service
public class DailyStockBatch {

    private static final Logger log = LoggerFactory.getLogger(DailyStockBatch.class);

    private final KafkaOffsetRepository offsets;
    private final ProductStockRepository stocks;
    private final JdbcTemplate jdbc;
    private final String bootstrap;
    private final String topic;

    public DailyStockBatch(KafkaOffsetRepository offsets, ProductStockRepository stocks, JdbcTemplate jdbc,
                           @Value("${spring.kafka.bootstrap-servers}") String bootstrap,
                           @Value("${shop.topic}") String topic) {
        this.offsets = offsets;
        this.stocks = stocks;
        this.jdbc = jdbc;
        this.bootstrap = bootstrap;
        this.topic = topic;
    }

    /**
     * Une seule transaction BD : déduplication + décréments + offsets.
     * Si ça échoue (vendredi soir...), rien n'est commité, les offsets n'avancent pas :
     * le prochain run relit les mêmes messages (rétention Kafka) sans perte ni double décompte.
     */
    @Transactional
    public int run() {
        Map<Integer, Long> start = new HashMap<>();
        offsets.findByTopic(topic).forEach(o -> start.put(o.getPartitionNo(), o.getNextOffset()));

        var result = EventReader.readToEnd(bootstrap, topic, start);
        List<StockEvent> events = result.events();

        Map<String, Integer> deltaBySku = new HashMap<>();
        int applied = 0;
        for (StockEvent e : events) {
            // 1 = nouvel évènement, 0 = déjà traité (doublon de l'outbox)
            int inserted = jdbc.update(
                    "INSERT INTO processed_event(event_id) VALUES (?) ON CONFLICT DO NOTHING", e.eventId());
            if (inserted == 1) {
                deltaBySku.merge(e.sku(), e.quantity(), Integer::sum);
                applied++;
            }
        }
        deltaBySku.forEach(stocks::decrement);
        result.nextOffsets().forEach((partition, next) -> offsets.save(new KafkaOffset(topic, partition, next)));

        log.info("Batch terminé : {} évènements lus, {} appliqués, {} produits mis à jour",
                events.size(), applied, deltaBySku.size());
        return applied;
    }
}
