package is.project3.utils;

import com.google.gson.Gson;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

/**
 * Utility class to consume latest data from Kafka topics
 */
public class KafkaConsumerUtils {
    
    private static final String BOOTSTRAP_SERVERS = "broker1:9092";
    private static final Gson gson = new Gson();
    
    public static List<Map<String, Object>> consumeLatestFromTopic(String topic, int maxMessages) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "rest-api-consumer-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        
        List<Map<String, Object>> results = new ArrayList<>();
        
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            
            // Poll to get assignment
            consumer.poll(Duration.ofMillis(1000));
            consumer.seekToBeginning(consumer.assignment());
            
            int messagesRead = 0;
            int emptyPolls = 0;
            Map<String, Map<String, Object>> latestByKey = new LinkedHashMap<>();
            
            while (messagesRead < maxMessages * 10 && emptyPolls < 10) { // Read more to get latest
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(3000));
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                
                emptyPolls = 0;
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        Map<String, Object> data = gson.fromJson(record.value(), Map.class);
                        String id = (String) data.get("id");
                        if (id != null) {
                            latestByKey.put(id, data);
                        }
                        messagesRead++;
                    } catch (Exception e) {
                        // Skip malformed messages
                    }
                }
            }
            
            results.addAll(latestByKey.values());
            
        } catch (Exception e) {
            System.err.println("Kafka consumer error for topic " + topic + ": " + e.getMessage());
        }
        
        return results;
    }
    
    public static Map<String, Object> consumeSingleLatest(String topic) {
        List<Map<String, Object>> results = consumeLatestFromTopic(topic, 100);
        return results.isEmpty() ? null : results.get(results.size() - 1);
    }
}
