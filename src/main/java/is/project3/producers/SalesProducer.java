package is.project3.producers;

import com.google.gson.Gson;
import is.project3.models.Sale;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Random;

/**
 * Producer que simula vendas de livros para clientes.
 * Gera transações aleatórias de venda com informação de país e envia para Kafka.
 */
public class SalesProducer {
    
    private static final String TOPIC = "SalesTopic";
    private static final String BOOTSTRAP_SERVERS = "broker1:9092";
    private static final int NUM_BOOKS = 10; // IDs 1-10 (conforme SQL inicial)
    private static final int NUM_COUNTRIES = 8; // IDs 1-8 (conforme SQL inicial)
    private static final int DELAY_MS = 800; // 0.8 segundos entre mensagens
    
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
        
        System.out.println("🛍️  Sales Producer iniciado!");
        System.out.println("📤 Enviando para topic: " + TOPIC);
        System.out.println("⏱️  Intervalo: " + DELAY_MS + "ms");
        System.out.println();
        
        // Shutdown hook para fechar gracefully
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n🛑 Encerrando producer...");
            producer.close();
        }));
        
        int messageCount = 0;
        
        // Loop infinito gerando vendas
        while (true) {
            try {
                // Gerar venda aleatória
                int bookId = random.nextInt(NUM_BOOKS) + 1; // 1-10
                double price = 10.0 + (random.nextDouble() * 50.0); // $10-$60
                int units = random.nextInt(50) + 1; // 1-50 unidades
                int countryId = random.nextInt(NUM_COUNTRIES) + 1; // 1-8
                long timestamp = System.currentTimeMillis();
                
                Sale sale = new Sale(bookId, price, units, countryId, timestamp);
                
                // Serializar para JSON
                String key = "book-" + bookId; // Chave = book-{id}
                String value = gson.toJson(sale);
                
                // Enviar para Kafka
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, key, value);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("❌ Erro ao enviar: " + exception.getMessage());
                    }
                });
                
                messageCount++;
                System.out.printf("💰 [%d] Venda: Livro %d, %d unidades @ $%.2f = $%.2f (País %d)%n", 
                    messageCount, bookId, units, price, sale.getTotalAmount(), countryId);
                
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
