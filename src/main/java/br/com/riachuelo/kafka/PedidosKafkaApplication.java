package br.com.riachuelo.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaZKBroker;

@SpringBootApplication
public class PedidosKafkaApplication {
    public static void main(String[] args) {
        SpringApplication.run(PedidosKafkaApplication.class, args);
    }
    @Bean
    public EmbeddedKafkaBroker embeddedKafkaBroker() {
        return new EmbeddedKafkaZKBroker(1, true, 3, "pedidos-criados").kafkaPorts(9092);
    }
}
