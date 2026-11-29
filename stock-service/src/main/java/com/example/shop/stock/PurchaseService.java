package com.example.shop.stock;

import com.example.shop.common.IgniteSupport;
import com.example.shop.common.StockEvent;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.transactions.Transaction;
import org.apache.ignite.transactions.TransactionConcurrency;
import org.apache.ignite.transactions.TransactionIsolation;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;

@Service
public class PurchaseService {

    public static class OutOfStockException extends RuntimeException {
        public OutOfStockException(String sku) { super("Stock insuffisant pour " + sku); }
    }

    private final Ignite ignite;
    private final IgniteCache<String, Integer> stock;
    private final IgniteCache<String, String> outbox;

    public PurchaseService(Ignite ignite) {
        this.ignite = ignite;
        this.stock = IgniteSupport.stock(ignite);
        this.outbox = IgniteSupport.outbox(ignite);
    }

    /**
     * Décrémente le stock ET écrit l'évènement dans l'outbox dans UNE transaction Ignite :
     * soit les deux sont visibles, soit aucun. Aucun appel Kafka ici -> pas de double écriture.
     */
    public int purchase(String sku, int quantity) {
        try (Transaction tx = ignite.transactions()
                .txStart(TransactionConcurrency.PESSIMISTIC, TransactionIsolation.REPEATABLE_READ)) {
            Integer current = stock.get(sku);
            if (current == null || current < quantity) {
                throw new OutOfStockException(sku);
            }
            int remaining = current - quantity;
            stock.put(sku, remaining);
            var event = new StockEvent(UUID.randomUUID().toString(), sku, quantity, Instant.now().toEpochMilli());
            outbox.put(event.eventId(), event.toJson());
            tx.commit();
            return remaining;
        }
    }

    public Integer stockOf(String sku) {
        return stock.get(sku);
    }
}
