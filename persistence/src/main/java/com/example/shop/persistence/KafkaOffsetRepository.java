package com.example.shop.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface KafkaOffsetRepository extends JpaRepository<KafkaOffset, String> {
    List<KafkaOffset> findByTopic(String topic);
}
