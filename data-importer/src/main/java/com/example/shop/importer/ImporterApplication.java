package com.example.shop.importer;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.zip.GZIPInputStream;

/**
 * Importe des produits depuis le dump Open Food Facts (TSV, .gz ou non ; URL ou fichier local)
 * dans les tables product et product_stock. Le flux est lu en streaming et arrêté à la limite demandée.
 */
@SpringBootApplication(scanBasePackages = "com.example.shop")
public class ImporterApplication {
    public static void main(String[] args) {
        System.exit(SpringApplication.exit(SpringApplication.run(ImporterApplication.class, args)));
    }
}

@Component
class ProductImporter implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(ProductImporter.class);
    private static final int BATCH = 2000;

    private final JdbcTemplate jdbc;
    private final String source;
    private final int limit;
    private final int maxStock;

    ProductImporter(JdbcTemplate jdbc,
                    @Value("${import.source}") String source,
                    @Value("${import.limit:100000}") int limit,
                    @Value("${import.max-stock:1000}") int maxStock) {
        this.jdbc = jdbc;
        this.source = source;
        this.limit = limit;
        this.maxStock = maxStock;
    }

    @Override
    public void run(String... args) throws Exception {
        var format = CSVFormat.TDF.builder().setQuote(null).setHeader().setSkipHeaderRecord(true)
                .setIgnoreSurroundingSpaces(false).build();
        var random = new Random(42);
        List<Object[]> products = new ArrayList<>();
        List<Object[]> stocks = new ArrayList<>();
        int total = 0;

        try (InputStream in = open();
             var parser = CSVParser.parse(new InputStreamReader(in, StandardCharsets.UTF_8), format)) {
            for (CSVRecord r : parser) {
                String code = get(r, "code");
                String name = get(r, "product_name");
                if (code == null || name == null || code.length() > 64) continue;
                String category = get(r, "main_category_en");
                if ("en:null".equals(category)) category = null;
                products.add(new Object[]{code, truncate(name, 500), truncate(get(r, "brands"), 300),
                        truncate(category, 300)});
                stocks.add(new Object[]{code, 1 + random.nextInt(maxStock)});
                if (++total % BATCH == 0) flush(products, stocks);
                if (total >= limit) break;
            }
        }
        flush(products, stocks);
        log.info("{} produits importés.", total);
    }

    private void flush(List<Object[]> products, List<Object[]> stocks) {
        if (products.isEmpty()) return;
        jdbc.batchUpdate("INSERT INTO product(sku,name,brand,category) VALUES (?,?,?,?) ON CONFLICT DO NOTHING", products);
        jdbc.batchUpdate("INSERT INTO product_stock(sku,quantity) VALUES (?,?) ON CONFLICT DO NOTHING", stocks);
        products.clear();
        stocks.clear();
    }

    private InputStream open() throws Exception {
        InputStream raw = source.startsWith("http")
                ? URI.create(source).toURL().openStream()
                : Files.newInputStream(Path.of(source));
        return source.endsWith(".gz") ? new GZIPInputStream(raw, 1 << 16) : raw;
    }

    private static String get(CSVRecord r, String col) {
        if (!r.isMapped(col) || !r.isSet(col)) return null;
        String v = r.get(col).trim();
        return v.isEmpty() ? null : v;
    }

    private static String truncate(String s, int max) {
        return s == null || s.length() <= max ? s : s.substring(0, max);
    }
}
