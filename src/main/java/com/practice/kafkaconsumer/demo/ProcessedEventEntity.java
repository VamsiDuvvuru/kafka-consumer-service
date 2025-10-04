package com.practice.kafkaconsumer.demo;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

@Entity
@Table(name ="processed_events")
@NoArgsConstructor
@AllArgsConstructor
@Data
public class ProcessedEventEntity implements Serializable {

    @Id
    @GeneratedValue
    private int id;

    @Column(nullable = false , unique = true)
    private String messageId;

}

