package dev.kritchalach.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.kritchalach.kafka.UnitPriceDefinedEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
public class KafkaApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaApplication.class, args);
    }

    @Bean
    public NewTopic topic() {
        return TopicBuilder.name("unit-price-defined")
                .partitions(1)
                .replicas(1)
                .build();
    }

    @KafkaListener(id = "unitPriceListener", groupId = "myGroup", topics = "unit-price-defined")
    public void listen(String message) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            UnitPriceDefinedEvent event = mapper.readValue(message, UnitPriceDefinedEvent.class);
            System.out.println("Received UnitPriceDefined Event:");
            System.out.println("  Unit ID     : " + event.getUnitId());
            System.out.println("  Project     : " + event.getProjectName());
            System.out.println("  Price/Unit  : " + event.getPricePerUnit());
            System.out.println("  Area (sqm)  : " + event.getAreaSqm());
        } catch (Exception e) {
            System.err.println("Failed to parse event: " + e.getMessage());
        }
    }
}
