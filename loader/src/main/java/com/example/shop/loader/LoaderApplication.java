package com.example.shop.loader;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication(scanBasePackages = "com.example.shop")
public class LoaderApplication {
    public static void main(String[] args) {
        new SpringApplicationBuilder(LoaderApplication.class).web(WebApplicationType.NONE).run(args);
    }
}
