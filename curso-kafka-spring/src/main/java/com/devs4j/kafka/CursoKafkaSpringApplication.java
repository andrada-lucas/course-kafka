package com.devs4j.kafka;

import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

import io.micrometer.core.instrument.MeterRegistry;

@SpringBootApplication
public class CursoKafkaSpringApplication {

	private static final Logger log = LoggerFactory.getLogger(CursoKafkaSpringApplication.class);

	@Autowired
	private KafkaTemplate<String, String> kafkaTemplate;

	@Autowired
	private MeterRegistry meterRegistry;

//	@Autowired
//	private KafkaListenerEndpointRegistry registry;

	@KafkaListener(id = "devs4jId", autoStartup = "true", topics = "devs4j-topic", containerFactory = "kafkaListenerContainerFactory", groupId = "devs4j-group", properties = {
			"max.poll.interval.ms:4000", "max.poll.records:50" })
	public void listen(List<ConsumerRecord<String, String>> messages) {
		log.info("Messages received {} ", messages.size());
//		log.info("Start reading batch messages");
		for (ConsumerRecord<String, String> message : messages) {
//			log.info("Partition = {}, Offset = {}, Key = {}, Value = {} ", message.partition(), message.offset(),
//					message.key(), message.value());
		}
//		log.info("End reading batch messages");
	}

	public static void main(String[] args) {
		SpringApplication.run(CursoKafkaSpringApplication.class, args);
	}

	@Scheduled(fixedDelay = 2000, initialDelay = 100)
	public void sendKafkaMessages() {
		for (int i = 0; i < 200; i++) {
			kafkaTemplate.send("devs4j-topic", String.valueOf(i), String.format("Sample message %d", i));
		}
	}

	@Scheduled(fixedDelay = 2000, initialDelay = 500)
	public void printMetrics() {
//		double count = meterRegistry.get("kafka.producer.node.request.total").functionCounter().count();
//		log.info("Count {} ", count);
		
//		FunctionCounter counter = meterRegistry.get("kafka.producer.node.request.total").tag("spring.id", "<tuClientId>").functionCounter();
//		log.info("Count {} ", counter);
		meterRegistry.getMeters().forEach(meter -> System.out.println(meter.getId()));


	}

//	@Override
//	public void run(String... args) throws Exception {
//		CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send("devs4j-topic", "Sample message");
//		future.thenAccept(result -> {
//			log.info("Message sent ", result.getRecordMetadata().offset());
//		}).exceptionally(ex -> {
//			log.error("Error sending message", ex);
//			return null;
//		});
//
//	}

//	@Override
//	public void run(String... args) throws Exception {
//		for (int i = 0; i < 100; i++) {
//			kafkaTemplate.send("devs4j-topic", String.valueOf(i), String.format("Sample message %d", i));
//		}
//
//		log.info("Waiting to start");
//		Thread.sleep(5000);
//		log.info("Starting");
//		registry.getListenerContainer("devs4jId").start();
//		Thread.sleep(5000);
//		registry.getListenerContainer("devs4jId").stop();
//	}

}
