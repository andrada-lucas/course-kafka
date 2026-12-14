package com.devs4j.kafka.config;

import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.micrometer.core.instrument.MeterRegistry;

@Configuration
public class MetricsConfig {
	@Bean
	public CommandLineRunner demoMetrics(MeterRegistry registry) {
		return args -> {
			registry.counter("custom.test.counter").increment();
		};
	}
}