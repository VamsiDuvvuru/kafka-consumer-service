package com.practice.kafkaconsumer.demo.handler;

import com.practice.kafkaconsumer.core.ProductCreateEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@KafkaListener(topics = "product-event")
public class ProductEventHandler {


    @KafkaHandler
    public void handle(ProductCreateEvent productCreateEvent){
        log.info("Received product create event : " + productCreateEvent);
        log.info("Product created with id : " + productCreateEvent.getProductId());
        log.info("Product created with title : " + productCreateEvent.getTitle());
        log.info("Product created with price : " + productCreateEvent.getPrice());
        log.info("Product created with quantity : " + productCreateEvent.getQuantity());
    }
}
