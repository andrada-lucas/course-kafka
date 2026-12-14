package com.devs4j.kafka.config;

import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;

import io.micrometer.observation.ObservationRegistry;

@Configuration
@EnableKafka
@EnableScheduling
public class KafkaConfiguration {

	private final KafkaProperties kafkaProperties;
	private final ObservationRegistry observationRegistry;

	public KafkaConfiguration(KafkaProperties kafkaProperties, ObservationRegistry observationRegistry) {
		this.kafkaProperties = kafkaProperties;
		this.observationRegistry = observationRegistry;
	}

	@Bean
	public ProducerFactory<String, String> producerFactory() {
		// Usa las propiedades del application.properties sin modificar el factory
		return new DefaultKafkaProducerFactory<>(kafkaProperties.buildProducerProperties());
	}

	@Bean
	public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
		KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
		template.setObservationRegistry(observationRegistry);
		return template;
	}

	@Bean
	public ConsumerFactory<String, String> consumerFactory() {
		return new DefaultKafkaConsumerFactory<>(kafkaProperties.buildConsumerProperties());
	}

	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
			ConsumerFactory<String, String> consumerFactory) {
		ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(consumerFactory);
		factory.setBatchListener(true);
		return factory;
	}
}
