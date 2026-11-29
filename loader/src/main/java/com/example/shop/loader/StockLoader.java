package com.example.shop.loader;

import com.example.shop.common.EventReader;
import com.example.shop.common.IgniteSupport;
import com.example.shop.common.StockEvent;
import com.example.shop.persistence.KafkaOffsetRepository;
import com.example.shop.persistence.ProductStock;
import com.example.shop.persistence.ProductStockRepository;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteDataStreamer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Initialisation / reprise après panne du cache Ignite (nœud client, le cluster = les nœuds API) :
 *  1. charge le snapshot BD (stock au dernier batch) ;
 *  2. rejoue depuis Kafka les évènements postérieurs aux offsets du dernier batch.
 * Ne s'exécute que si le cache est vide (ou avec --force), pour ne jamais écraser un cluster vivant.
 */
@Component
public class StockLoader implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(StockLoader.class);

    private final ProductStockRepository stocks;
    private final KafkaOffsetRepository offsets;
    private final String addresses;
    private final String bootstrap;
    private final String topic;

    public StockLoader(ProductStockRepository stocks, KafkaOffsetRepository offsets,
                       @Value("${ignite.addresses}") String addresses,
                       @Value("${spring.kafka.bootstrap-servers}") String bootstrap,
                       @Value("${shop.topic}") String topic) {
        this.stocks = stocks;
        this.offsets = offsets;
        this.addresses = addresses;
        this.bootstrap = bootstrap;
        this.topic = topic;
    }

    @Override
    public void run(ApplicationArguments args) {
        try (Ignite ignite = IgniteSupport.start("loader", true, addresses)) {
            IgniteCache<String, Integer> cache = IgniteSupport.stock(ignite);
            if (!args.containsOption("force") && cache.size() > 0) {
                log.info("Le cache stock contient déjà {} produits : rien à charger (utiliser --force).", cache.size());
                return;
            }

            long loaded = 0;
            try (IgniteDataStreamer<String, Integer> streamer = ignite.dataStreamer(IgniteSupport.STOCK_CACHE)) {
                streamer.allowOverwrite(true);
                for (ProductStock p : stocks.findAll()) {
                    streamer.addData(p.getSku(), p.getQuantity());
                    loaded++;
                }
            }
            log.info("{} produits chargés depuis la BD.", loaded);

            Map<Integer, Long> start = new HashMap<>();
            offsets.findByTopic(topic).forEach(o -> start.put(o.getPartitionNo(), o.getNextOffset()));
            var replay = EventReader.readToEnd(bootstrap, topic, start);

            // Les évènements du topic sont tous postérieurs au dernier batch (offsets commités avec le stock)
            Map<String, Integer> delta = new HashMap<>();
            for (StockEvent e : replay.events()) delta.merge(e.sku(), e.quantity(), Integer::sum);
            delta.forEach((sku, qty) -> cache.invoke(sku, (entry, a) -> {
                if (entry.exists()) entry.setValue(entry.getValue() - qty);
                return null;
            }));
            log.info("Rejeu Kafka : {} évènements appliqués sur {} produits.", replay.events().size(), delta.size());
        }
    }
}
