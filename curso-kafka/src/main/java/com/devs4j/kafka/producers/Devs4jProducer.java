package com.devs4j.kafka.producers;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Devs4jProducer {

	private static final Logger log = LoggerFactory.getLogger(Devs4jProducer.class);

	public static void main(String[] args) {

		long startTime = System.currentTimeMillis();

		Properties props = new Properties();
		props.put("bootstrap.servers", "localhost:9092"); // Broker de kafka al que nos vamos a conectar.
		props.put("acks", "all"); //
		props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

		props.put("linger.ms", "15"); // Default value = 0

		try (Producer<String, String> producer = new KafkaProducer<>(props);) {
			for (int i = 0; i < 1000000; i++) {
				producer.send(new ProducerRecord<>("devs4j-topic", String.valueOf(i), "devs4j-value"));
			}
			producer.flush();
		}
		// 1.539 ms to send 1.000.000
		// 1.507 ms to send 1.000.000 and linger.ms = 0
		// 1.363 ms to send 1.000.000 and linger.ms = 6 -- THE BEST OPTION
		// 1.412 ms to send 1.000.000 and linger.ms = 4
		// 1.393 ms to send 1.000.000 and linger.ms = 10
		// 1.380 ms to send 1.000.000 and linger.ms = 15
		log.info("Processing time = {} ms ", (System.currentTimeMillis() - startTime));

	}

}
