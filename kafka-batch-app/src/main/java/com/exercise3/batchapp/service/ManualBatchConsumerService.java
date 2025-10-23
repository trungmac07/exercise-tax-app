package com.exercise3.batchapp.service;

import com.exercise3.batchapp.config.KafkaConfig;
import com.exercise3.batchapp.dto.BatchConsumeResponse;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.*;

@Service
public class ManualBatchConsumerService {


    private final String topicName;
    private final String groupId;

    @Autowired
    private KafkaConsumer<String, String> consumer;

    private final Object consumerLock = new Object();
    private final Logger logger = LoggerFactory.getLogger(ManualBatchConsumerService.class);

    public ManualBatchConsumerService(
            @Value("${spring.kafka.consumer.group-id:kafka-batch-consumer}") String groupId) {
        this.topicName = KafkaConfig.TOPIC_NAME;
        this.groupId = groupId;
    }


    public BatchConsumeResponse consumeBatch(int maxRecords) {
        synchronized (consumerLock) {
            List<String> events = new ArrayList<>();

            try {

                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));

                int processedCount = 0;
                for (ConsumerRecord<String, String> record : records) {
                    events.add(record.value());
                    processedCount++;

                    logger.debug("Consume successfully: Partition: {}, Offset: {}, Key: {}, Value: {}",
                            record.partition(), record.offset(), record.key(), record.value());

                    if (processedCount >= maxRecords)
                        break;

                }

                if (processedCount > 0)
                    commitProcessedRecords(records, processedCount);

                long remaining = calculateRemainingMessages();

                logger.info("Polled {} messages, processed {}, {} remaining",
                        records.count(), processedCount, remaining);

                return BatchConsumeResponse.builder()
                        .events(events)
                        .remainingCount(remaining)
                        .hasMore(remaining > 0)
                        .build();

            } catch (Exception e) {
                logger.error("Error while consuming batch records", e);
                return BatchConsumeResponse.builder().build();
            }
        }
    }

    private void commitProcessedRecords(ConsumerRecords<String, String> records, int processedCount) {
        Map<TopicPartition, OffsetAndMetadata> offsetMap = new HashMap<>();
        int count = 0;

        for (ConsumerRecord<String, String> record : records) {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            if (count < processedCount)
            {
                // Update offset for consumed messages
                offsetMap.put(tp, new OffsetAndMetadata(record.offset() + 1));
                count++;
            } else
            {
                // Reset offset for messages which are not consumed
                if (!offsetMap.containsKey(tp))
                    offsetMap.put(tp, new OffsetAndMetadata(record.offset()));
            }
        }

        if (!offsetMap.isEmpty())
        {
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(consumer.assignment());
            for (Map.Entry<TopicPartition, Long> entry : endOffsets.entrySet())
                logger.debug("End offsets for partition {}: {}", entry.getKey().partition(), entry.getValue());


            consumer.commitSync(offsetMap);
            for(TopicPartition partition: consumer.assignment())
            {
                if(offsetMap.containsKey(partition))
                    consumer.seek(partition, offsetMap.get(partition));
            }

            logger.info("Committed offsets for {} records: {}", processedCount, offsetMap);
        }
    }

    private long calculateRemainingMessages()
    {
        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty())
            return 0L;

        long remaining = 0L;
        try
        {
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(assignment);

            for (TopicPartition tp : assignment)
            {
                long currentPosition = consumer.position(tp);
                Long endOffset = endOffsets.get(tp);

                if (endOffset != null && endOffset > currentPosition)
                {
                    long partitionRemaining = endOffset - currentPosition;
                    remaining += partitionRemaining;

                    logger.debug("Partition {}: current={}, end={}, remaining={}",
                            tp, currentPosition, endOffset, partitionRemaining);
                }
            }
        }
        catch (Exception e)
        {
            logger.warn("Failed to calculate remaining messages", e);
        }

        return remaining;
    }
}

