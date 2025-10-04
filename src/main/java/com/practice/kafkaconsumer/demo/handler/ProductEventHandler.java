package com.practice.kafkaconsumer.demo.handler;

import com.practice.kafkaconsumer.core.ProductCreateEvent;
import com.practice.kafkaconsumer.demo.Exception.NotRetryableException;
import com.practice.kafkaconsumer.demo.ProcessedEventEntity;
import com.practice.kafkaconsumer.demo.repository.ProcesssedEventRepo;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@KafkaListener(topics = "product-event")
public class ProductEventHandler {

    private final ProcesssedEventRepo processsedEventRepo;

    public ProductEventHandler(ProcesssedEventRepo processsedEventRepo) {
        this.processsedEventRepo = processsedEventRepo;
    }

    @KafkaHandler
    public void handle(@Payload ProductCreateEvent productCreateEvent ,
                       @Header(value = "messageId" ,required = false) String productId ,
                       @Header(value = "key" , required = false) String key){
        log.info("productId from header : " + productId);
        log.info("key from header : " + key);
        checkEventIsProcessed(productId);
        log.info("Received product create event : " + productCreateEvent);
        log.info("Product created with id : " + productCreateEvent.getProductId());
        log.info("Product created with title : " + productCreateEvent.getTitle());
        log.info("Product created with price : " + productCreateEvent.getPrice());
        log.info("Product created with quantity : " + productCreateEvent.getQuantity());
        saveProcessedEvent(productId);
    }


    private void checkEventIsProcessed(String messageId){
        ProcessedEventEntity processedEventEntity = processsedEventRepo.findByMessageId(messageId);
        if(processedEventEntity != null){
            log.warn("Event already processed for message id : " + messageId);
            throw new NotRetryableException("Event already processed");
        }
    }

    private void saveProcessedEvent(String productId){
        ProcessedEventEntity processedEventEntity =
                new ProcessedEventEntity();
        processedEventEntity.setMessageId(productId);
        processsedEventRepo.save(processedEventEntity);
        log.info("Processed event saved for message id : " + productId);
    }
}
