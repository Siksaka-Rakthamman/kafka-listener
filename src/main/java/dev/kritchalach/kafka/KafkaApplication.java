package dev.kritchalach.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;

// reference : https://docs.spring.io/spring-kafka/reference/index.html

@SpringBootApplication
public class KafkaApplication {

	public static void main(String[] args) {
		SpringApplication.run(KafkaApplication.class, args);
	}

	// @Bean
	// public KafkaAdmin admin() {
	// 	Map<String, Object> configs = new HashMap<>();
	// 	configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:29092");
	// 	return new KafkaAdmin(configs);
	// }

	@Bean
    public NewTopic topic() {
        return TopicBuilder.name("test-topic")
                .partitions(1)
                .replicas(1)
                .build();
    }

    @KafkaListener(id = "myId", groupId = "MyGroup", topics = "test-topic")
    public void listen(String in) {
        System.out.println(in);
    }

}
