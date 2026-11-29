package com.example.shop.batch;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class BatchTrigger implements ApplicationRunner {

    private final DailyStockBatch batch;
    private final boolean runOnStart;

    public BatchTrigger(DailyStockBatch batch, @Value("${shop.batch.run-on-start:false}") boolean runOnStart) {
        this.batch = batch;
        this.runOnStart = runOnStart;
    }

    @Scheduled(cron = "${shop.batch.cron:0 0 2 * * *}")
    public void nightly() {
        batch.run();
    }

    @Override
    public void run(ApplicationArguments args) {
        if (runOnStart) batch.run();
    }
}
