package com.jwteeba.bluesky_kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.DefaultTransactionIdSuffixStrategy;

@Configuration
public class TransactionConfiguration {
    @Bean
    public BeanPostProcessor transactionalPublisher(
            @Value("${stream.transaction-prefix}") String prefix) {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessBeforeInitialization(Object bean, String beanName) {
                if (bean instanceof DefaultKafkaProducerFactory) {
                    DefaultKafkaProducerFactory<?, ?> factory = (DefaultKafkaProducerFactory<?, ?>) bean;
                    factory.setTransactionIdPrefix(prefix);
                    factory.setTransactionIdSuffixStrategy(new DefaultTransactionIdSuffixStrategy(1));
                }
                return bean;
            }
        };
    }

    @Bean
    public NewTopic checkpointTopic(@Value("${stream.topic}") String topic) {
        return TopicBuilder.name(topic + ".checkpoints").partitions(1).replicas(1)
                .config("cleanup.policy", "compact").build();
    }
}
