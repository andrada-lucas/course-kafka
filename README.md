# Apache Kafka Masterclass & Spring Kafka Integration

![Java](https://img.shields.io/badge/Java-17%20%7C%201.8-orange?style=flat-square&logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5.3-green?style=flat-square&logo=springboot)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.1-black?style=flat-square&logo=apachekafka)
![Maven](https://img.shields.io/badge/Maven-Build-red?style=flat-square&logo=apachemaven)

Welcome to my Apache Kafka learning and practice repository! This project contains hands-on implementations covering core Java Kafka client APIs as well as enterprise-grade Spring Boot integration with Spring Kafka.

---

## 📂 Repository Structure

```text
course-kafka/
├── curso-kafka/          # Core Java Apache Kafka clients (Producers & Consumers)
└── curso-kafka-spring/   # Spring Boot microservice integration using Spring Kafka
```

---

### 1. `curso-kafka/` (Core Java Kafka Clients)
Focused on low-level configuration and understanding the inner workings of Apache Kafka clients (`kafka-clients`):
* **Producers:** Key-value message production, custom message ordering (`Devs4jProducerOrder`), and explicit partition assignment (`Devs4jProducerAssign`).
* **Callbacks & Asynchronous Handling:** Handling record delivery results asynchronously via callbacks (`Devs4jCallbackProducer`, `Devs4jLambdaProducer`).
* **Consumers:** Polling loops, manual offset commits (`Devs4jConsumerCommitManual`), and specific partition assignment (`Devs4jConsumerAssign`).
* **Multithreading:** Scalable consumer implementations using dedicated threads (`Devs4jThreadConsumer`, `Devs4jMultiThreadConsumer`).
* **Transactions:** Exactly-once semantics and transactional producers/consumers (`TransactionalProducer`, `TransactionalConsumer`).

### 2. `curso-kafka-spring/` (Spring Boot & Spring Kafka)
Production-ready configuration and integration using Spring Boot 3.x and Spring Kafka:
* **Configuration:** Advanced consumer/producer factory setups (`KafkaConfiguration`, `OldKafkaConfiguration`).
* **Observability:** Custom metrics configuration using Micrometer and Prometheus integration (`MetricsConfig`, Spring Boot Actuator).
* **Testing:** Integration tests leveraging Spring Kafka Test utilities.

---

## 🚀 Key Concepts Learned
- **Event-Driven Architecture (EDA):** Decoupling services through asynchronous event streaming.
- **Partitioning & Ordering:** Controlling message distribution across partitions to guarantee ordering keys.
- **Consumer Groups & Offset Management:** Managing offset commits (automatic vs. manual) and consumer rebalancing.
- **Resiliency & Transactions:** Ensuring transactional consistency across message processing pipelines.

---

## 👤 Author

Developed by **Lucas Andrada**  
GitHub: [@andrada-lucas](https://github.com/andrada-lucas)
