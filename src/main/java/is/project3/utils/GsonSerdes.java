package is.project3.utils;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Custom Serdes using Gson for JSON serialization/deserialization
 */
public class GsonSerdes {
    
    private static final Gson gson = new GsonBuilder().create();
    
    public static <T> Serde<T> serde(Class<T> type) {
        return new GsonSerde<>(type);
    }
    
    private static class GsonSerde<T> implements Serde<T> {
        private final Class<T> type;
        
        public GsonSerde(Class<T> type) {
            this.type = type;
        }
        
        @Override
        public Serializer<T> serializer() {
            return new GsonSerializer<>();
        }
        
        @Override
        public Deserializer<T> deserializer() {
            return new GsonDeserializer<>(type);
        }
    }
    
    private static class GsonSerializer<T> implements Serializer<T> {
        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
        }
        
        @Override
        public byte[] serialize(String topic, T data) {
            if (data == null) {
                return null;
            }
            return gson.toJson(data).getBytes(StandardCharsets.UTF_8);
        }
        
        @Override
        public void close() {
        }
    }
    
    private static class GsonDeserializer<T> implements Deserializer<T> {
        private final Class<T> type;
        
        public GsonDeserializer(Class<T> type) {
            this.type = type;
        }
        
        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
        }
        
        @Override
        public T deserialize(String topic, byte[] data) {
            if (data == null) {
                return null;
            }
            return gson.fromJson(new String(data, StandardCharsets.UTF_8), type);
        }
        
        @Override
        public void close() {
        }
    }
}
