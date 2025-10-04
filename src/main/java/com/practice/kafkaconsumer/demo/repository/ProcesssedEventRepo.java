package com.practice.kafkaconsumer.demo.repository;

import com.practice.kafkaconsumer.demo.ProcessedEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface ProcesssedEventRepo extends JpaRepository<ProcessedEventEntity , Integer> {

    ProcessedEventEntity findByMessageId(String messageId);
}
