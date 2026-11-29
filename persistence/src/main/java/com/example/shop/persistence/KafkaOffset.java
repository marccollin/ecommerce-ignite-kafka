package com.example.shop.persistence;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** Prochain offset Kafka à lire par partition, mis à jour dans la même transaction que le stock. */
@Entity
@Table(name = "kafka_offset")
public class KafkaOffset {
    @Id
    private String id; // topic-partition
    private String topic;
    private int partitionNo;
    private long nextOffset;

    protected KafkaOffset() {}

    public KafkaOffset(String topic, int partitionNo, long nextOffset) {
        this.id = topic + "-" + partitionNo;
        this.topic = topic;
        this.partitionNo = partitionNo;
        this.nextOffset = nextOffset;
    }

    public String getTopic() { return topic; }
    public int getPartitionNo() { return partitionNo; }
    public long getNextOffset() { return nextOffset; }
}
