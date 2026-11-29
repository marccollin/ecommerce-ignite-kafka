package com.example.shop.stock;

import com.example.shop.common.IgniteSupport;
import org.apache.ignite.Ignite;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class IgniteConfig {

    /** Les nœuds de l'API sont les serveurs du cluster Ignite (données en RAM). */
    @Bean(destroyMethod = "close")
    Ignite ignite(@Value("${ignite.addresses}") String addresses,
                  @Value("${ignite.instance-name:stock-service}") String name) {
        return IgniteSupport.start(name, false, addresses);
    }
}
