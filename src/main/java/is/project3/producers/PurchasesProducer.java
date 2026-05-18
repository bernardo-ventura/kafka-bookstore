package is.project3.producers;

import com.google.gson.Gson;
import is.project3.models.Purchase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Random;

/**
 * Producer que simula compras de livros de publishers/editoras.
 * Gera transações aleatórias de compra e envia para Kafka.
 */
public class PurchasesProducer {
    
    private static final String TOPIC = "PurchasesTopic";
    private static final String BOOTSTRAP_SERVERS = "broker1:9092";
    private static final int NUM_BOOKS = 10; // IDs 1-10 (conforme SQL inicial)
    private static final int DELAY_MS = 1000; // 1 segundo entre mensagens
    
    public static void main(String[] args) {
        // Configurar producer
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all"); // Garantir entrega
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        Gson gson = new Gson();
        Random random = new Random();
        
        System.out.println("🛒 Purchases Producer iniciado!");
        System.out.println("📤 Enviando para topic: " + TOPIC);
        System.out.println("⏱️  Intervalo: " + DELAY_MS + "ms");
        System.out.println();
        
        // Shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n🛑 Encerrando producer...");
            producer.close();
        }));
        
        int messageCount = 0;
        
        // Loop infinito gerando compras
        while (true) {
            try {
                // Gerar compra aleatória
                int bookId = random.nextInt(NUM_BOOKS) + 1; // 1-10
                double price = 5.0 + (random.nextDouble() * 45.0); // $5-$50
                int units = random.nextInt(100) + 1; // 1-100 unidades
                long timestamp = System.currentTimeMillis();
                
                Purchase purchase = new Purchase(bookId, price, units, timestamp);
                
                // Serializar para JSON
                String key = "book-" + bookId; // Chave = book-{id}
                String value = gson.toJson(purchase);
                
                // Enviar para Kafka
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, key, value);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("❌ Erro ao enviar: " + exception.getMessage());
                    }
                });
                
                messageCount++;
                System.out.printf("📦 [%d] Compra: Livro %d, %d unidades @ $%.2f = $%.2f%n", 
                    messageCount, bookId, units, price, purchase.getTotalAmount());
                
                // Aguardar antes da próxima mensagem
                Thread.sleep(DELAY_MS);
                
            } catch (InterruptedException e) {
                System.err.println("Producer interrompido");
                break;
            } catch (Exception e) {
                System.err.println("❌ Erro: " + e.getMessage());
                e.printStackTrace();
            }
        }
        
        producer.close();
    }
}
