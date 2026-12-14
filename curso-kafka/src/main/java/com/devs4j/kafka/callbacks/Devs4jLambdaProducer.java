package com.devs4j.kafka.callbacks;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Devs4jLambdaProducer {

	private static final Logger log = LoggerFactory.getLogger(Devs4jLambdaProducer.class);

	public static void main(String[] args) {

		long startTime = System.currentTimeMillis();

		Properties props = new Properties();
		props.put("bootstrap.servers", "localhost:9092"); // Broker de kafka al que nos vamos a conectar.
		props.put("acks", "all"); //
		props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

		props.put("linger.ms", "15"); // Default value = 0

		try (Producer<String, String> producer = new KafkaProducer<>(props);) {
			for (int i = 0; i < 10000; i++) {
				producer.send(new ProducerRecord<>("devs4j-topic", String.valueOf(i), "devs4j-value"),
						(metadata, exception) -> {
							if (exception != null) {
								log.error("There was an error {} ", exception.getMessage());
							}
							log.info("offset = {}, partition = {}, topic = {}", metadata.offset(), metadata.partition(),
									metadata.topic());
						});
			}
			producer.flush();
		}

		log.info("Processing time = {} ms ", (System.currentTimeMillis() - startTime));

	}

}
