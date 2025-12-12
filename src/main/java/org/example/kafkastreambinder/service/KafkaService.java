package org.example.kafkastreambinder.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.*;
import org.example.kafkastreambinder.model.Department;
import org.example.kafkastreambinder.model.JoinedValue;
import org.example.kafkastreambinder.model.MyEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Random;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

@Slf4j
@Service
public class KafkaService {
    @Bean
    public Supplier<Message<MyEvent>> producer() {
        return () -> {
            Department department = Department.values()[new Random().nextInt(Department.values().length)];
            MyEvent myEvent = new MyEvent("Jack", Department.TECH);
            return MessageBuilder.withPayload(myEvent)
                    .setHeader(KafkaHeaders.KEY, department.name())
                    .build();
        };
    }

    @Bean
    public Function<KStream<String, MyEvent>, KStream<String, String>> enhancer() {
        return input -> input.mapValues(MyEvent::name);
    }

    @Bean
    public Function<KStream<String, MyEvent>, KStream<String, String>> aggregate() {
        return input -> input
                .groupByKey()
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10)))
                .aggregate(
                        () -> 0L,
                        (k, v, aggregate) -> aggregate + 1,
                        Materialized.with(Serdes.String(), Serdes.Long())
                )
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream()
                .map((w, v) -> new KeyValue<>(w.key(), v.toString()));
    }

    @Bean
    public BiFunction<KStream<String, String>, KStream<String, String>, KStream<String, JoinedValue>> join() {
        return (input1 , input2) -> input1.join(input2,
                JoinedValue::new,
                JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofSeconds(10)),
                StreamJoined.with(Serdes.String(), Serdes.String(), Serdes.String()));
    }
}
