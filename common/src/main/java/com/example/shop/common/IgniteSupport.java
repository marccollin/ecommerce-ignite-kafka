package com.example.shop.common;

import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;

import java.util.List;

public final class IgniteSupport {

    /** Stock en RAM : sku -> quantité. */
    public static final String STOCK_CACHE = "stock";
    /** Outbox : eventId -> StockEvent JSON, écrit dans la même transaction que le stock. */
    public static final String OUTBOX_CACHE = "outbox";

    private IgniteSupport() {}

    /** @param addresses ex. "127.0.0.1:47500..47509" */
    public static Ignite start(String instanceName, boolean clientMode, String addresses) {
        var ipFinder = new TcpDiscoveryVmIpFinder().setAddresses(List.of(addresses));
        var cfg = new IgniteConfiguration()
                .setIgniteInstanceName(instanceName)
                .setClientMode(clientMode)
                .setDiscoverySpi(new TcpDiscoverySpi().setIpFinder(ipFinder))
                .setCacheConfiguration(cache(STOCK_CACHE), cache(OUTBOX_CACHE));
        return Ignition.start(cfg);
    }

    private static CacheConfiguration<String, Object> cache(String name) {
        return new CacheConfiguration<String, Object>(name)
                .setCacheMode(CacheMode.PARTITIONED)
                .setBackups(1)
                // TRANSACTIONAL requis pour une transaction atomique multi-caches
                .setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL);
    }

    public static IgniteCache<String, Integer> stock(Ignite ignite) {
        return ignite.cache(STOCK_CACHE);
    }

    public static IgniteCache<String, String> outbox(Ignite ignite) {
        return ignite.cache(OUTBOX_CACHE);
    }
}
