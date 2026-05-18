# Testando os Producers

## 📝 O que foi criado:

### **PurchasesProducer.java** (82 linhas)
- Simula **compras de livros** de publishers/editoras
- Gera dados aleatórios: `bookId`, `price`, `units`, `timestamp`
- Envia para topic: `PurchasesTopic`
- Chave da mensagem: `book-{id}`
- Valor: JSON do objeto `Purchase`
- Intervalo: **1 segundo** entre mensagens

### **SalesProducer.java** (84 linhas)
- Simula **vendas de livros** para clientes
- Gera dados aleatórios: `bookId`, `price`, `units`, `countryId`, `timestamp`
- Envia para topic: `SalesTopic`
- Chave da mensagem: `book-{id}`
- Valor: JSON do objeto `Sale`
- Intervalo: **0.8 segundos** entre mensagens

## 🧪 Como testar:

### 1. Compile o projeto
```bash
mvn clean compile
```

### 2. Em um terminal, rode o PurchasesProducer
```bash
mvn exec:java -Dexec.mainClass="is.project3.producers.PurchasesProducer"
```

Você deve ver algo como:
```
🛒 Purchases Producer iniciado!
📤 Enviando para topic: PurchasesTopic
⏱️  Intervalo: 1000ms

📦 [1] Compra: Livro 3, 45 unidades @ $23.45 = $1055.25
📦 [2] Compra: Livro 7, 12 unidades @ $37.89 = $454.68
...
```

### 3. Em outro terminal, rode o SalesProducer
```bash
mvn exec:java -Dexec.mainClass="is.project3.producers.SalesProducer"
```

Você deve ver algo como:
```
🛍️  Sales Producer iniciado!
📤 Enviando para topic: SalesTopic
⏱️  Intervalo: 800ms

💰 [1] Venda: Livro 5, 23 unidades @ $45.67 = $1050.41 (País 2)
💰 [2] Venda: Livro 1, 8 unidades @ $28.90 = $231.20 (País 6)
...
```

### 4. Verificar topics criados
Em outro terminal:
```bash
kafka-topics.sh --bootstrap-server broker1:9092 --list
```

Você deve ver (entre outros):
```
PurchasesTopic
SalesTopic
```

### 5. Consumir mensagens para verificar
```bash
# Ver mensagens de compras
kafka-console-consumer.sh --bootstrap-server broker1:9092 \
  --topic PurchasesTopic --from-beginning

# Ver mensagens de vendas (em outro terminal)
kafka-console-consumer.sh --bootstrap-server broker1:9092 \
  --topic SalesTopic --from-beginning
```

Você verá JSONs como:
```json
{"bookId":3,"price":23.45,"units":45,"timestamp":1716000000000}
{"bookId":5,"price":45.67,"units":23,"countryId":2,"timestamp":1716000000500}
```

### 6. Para parar
Pressione **Ctrl+C** em cada terminal dos producers.

## 🔍 O que verificar:

✅ **Compilação**: Sem erros  
✅ **Producers iniciam**: Mensagens de log aparecem  
✅ **Topics são criados**: `kafka-topics.sh` lista os topics  
✅ **Mensagens são enviadas**: Counter aumenta  
✅ **Dados estão corretos**: JSON válido com campos esperados  
✅ **Consumer recebe**: Mensagens aparecem no console consumer  

## ⚙️ Configurações importantes:

**Ambos os producers usam:**
- `BOOTSTRAP_SERVERS`: `broker1:9092`
- `ACKS`: `all` (garante que todos brokers confirmem)
- `RETRIES`: `3` (tenta 3 vezes em caso de falha)
- `KEY_SERIALIZER`: `StringSerializer`
- `VALUE_SERIALIZER`: `StringSerializer`

**Formato da chave:** `book-{id}` (ex: `book-1`, `book-5`)  
**Formato do valor:** JSON do objeto (Purchase ou Sale)

## 🐛 Possíveis erros:

**Erro: "Connection refused"**
- O Kafka não está rodando
- Verifique: `docker ps` para ver se containers estão ativos

**Erro: "Class not found"**
- Compile primeiro: `mvn clean compile`

**Erro: "Topic not created"**
- Kafka cria automaticamente no primeiro envio
- Aguarde alguns segundos

## ✅ Próximo passo:

Quando os producers estiverem funcionando corretamente, vamos para:
**Tarefa 7: Implementar Kafka Streams (17 requisitos)**
