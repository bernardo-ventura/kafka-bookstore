package is.project3.api;

import com.google.gson.Gson;
import io.javalin.Javalin;
import io.javalin.http.Context;
import is.project3.utils.DatabaseUtils;
import is.project3.utils.KafkaConsumerUtils;

import java.util.List;
import java.util.Map;

/**
 * REST API for Bookstore statistics
 * Port: 7000
 */
public class BookstoreAPI {
    
    private static final int PORT = 7000;
    private static final Gson gson = new Gson();
    
    public static void main(String[] args) {
        Javalin app = Javalin.create(config -> {
            config.http.defaultContentType = "application/json";
        }).start(PORT);
        
        System.out.println("🌐 Bookstore REST API iniciada na porta " + PORT);
        
        // Health check
        app.get("/", ctx -> ctx.json(Map.of(
            "service", "Bookstore API",
            "status", "running",
            "port", PORT
        )));
        
        // ===== MASTER DATA ENDPOINTS (PostgreSQL) =====
        
        app.get("/books", ctx -> {
            List<Map<String, Object>> books = DatabaseUtils.executeQuery(
                "SELECT book_id, title, author, isbn, genre FROM books ORDER BY book_id"
            );
            ctx.json(books);
        });
        
        app.get("/books/{id}", ctx -> {
            int id = Integer.parseInt(ctx.pathParam("id"));
            Map<String, Object> book = DatabaseUtils.executeQuerySingle(
                "SELECT book_id, title, author, isbn, genre FROM books WHERE book_id = " + id
            );
            if (book != null) {
                ctx.json(book);
            } else {
                ctx.status(404).json(Map.of("error", "Book not found"));
            }
        });
        
        app.get("/countries", ctx -> {
            List<Map<String, Object>> countries = DatabaseUtils.executeQuery(
                "SELECT country_id, country_name FROM countries ORDER BY country_id"
            );
            ctx.json(countries);
        });
        
        app.get("/countries/{id}", ctx -> {
            int id = Integer.parseInt(ctx.pathParam("id"));
            Map<String, Object> country = DatabaseUtils.executeQuerySingle(
                "SELECT country_id, country_name FROM countries WHERE country_id = " + id
            );
            if (country != null) {
                ctx.json(country);
            } else {
                ctx.status(404).json(Map.of("error", "Country not found"));
            }
        });
        
        // ===== POST ENDPOINTS (Add data) =====
        
        app.post("/countries", ctx -> {
            Map<String, Object> body = ctx.bodyAsClass(Map.class);
            String countryName = (String) body.get("country_name");
            
            if (countryName == null || countryName.trim().isEmpty()) {
                ctx.status(400).json(Map.of("error", "country_name is required"));
                return;
            }
            
            String sql = String.format(
                "INSERT INTO countries (country_name) VALUES ('%s')",
                countryName.replace("'", "''")
            );
            
            int result = DatabaseUtils.executeInsert(sql);
            if (result >= 0) {
                ctx.status(201).json(Map.of(
                    "message", "Country added successfully",
                    "country_name", countryName
                ));
            } else {
                ctx.status(500).json(Map.of("error", "Failed to add country"));
            }
        });
        
        app.post("/books", ctx -> {
            Map<String, Object> body = ctx.bodyAsClass(Map.class);
            String title = (String) body.get("title");
            String author = (String) body.get("author");
            String isbn = (String) body.get("isbn");
            String genre = (String) body.get("genre");
            
            if (title == null || title.trim().isEmpty()) {
                ctx.status(400).json(Map.of("error", "title is required"));
                return;
            }
            if (author == null || author.trim().isEmpty()) {
                ctx.status(400).json(Map.of("error", "author is required"));
                return;
            }
            
            String sql = String.format(
                "INSERT INTO books (title, author, isbn, genre) VALUES ('%s', '%s', '%s', '%s')",
                title.replace("'", "''"),
                author.replace("'", "''"),
                isbn != null ? isbn.replace("'", "''") : "",
                genre != null ? genre.replace("'", "''") : "General"
            );
            
            int result = DatabaseUtils.executeInsert(sql);
            if (result >= 0) {
                ctx.status(201).json(Map.of(
                    "message", "Book added successfully",
                    "title", title,
                    "author", author
                ));
            } else {
                ctx.status(500).json(Map.of("error", "Failed to add book"));
            }
        });
        
        // ===== STATISTICS ENDPOINTS (Kafka Topics) =====
        
        // Req 5: Revenue per book
        app.get("/stats/revenue-per-book", ctx -> {
            List<Map<String, Object>> data = KafkaConsumerUtils.consumeLatestFromTopic(
                "revenue-per-book-topic", 100
            );
            ctx.json(data);
        });
        
        app.get("/stats/revenue-per-book/{id}", ctx -> {
            int bookId = Integer.parseInt(ctx.pathParam("id"));
            String key = "book-" + bookId;
            List<Map<String, Object>> data = KafkaConsumerUtils.consumeLatestFromTopic(
                "revenue-per-book-topic", 100
            );
            Map<String, Object> result = data.stream()
                .filter(m -> key.equals(m.get("id")))
                .findFirst()
                .orElse(null);
            
            if (result != null) {
                ctx.json(result);
            } else {
                ctx.status(404).json(Map.of("error", "No revenue data for book " + bookId));
            }
        });
        
        // Req 6: Expenses per book
        app.get("/stats/expenses-per-book", ctx -> {
            List<Map<String, Object>> data = KafkaConsumerUtils.consumeLatestFromTopic(
                "expenses-per-book-topic", 100
            );
            ctx.json(data);
        });
        
        // Req 7: Profit per book
        app.get("/stats/profit-per-book", ctx -> {
            List<Map<String, Object>> data = KafkaConsumerUtils.consumeLatestFromTopic(
                "profit-per-book-topic", 100
            );
            ctx.json(data);
        });
        
        // Req 8: Total revenue
        app.get("/stats/total-revenue", ctx -> {
            Map<String, Object> data = KafkaConsumerUtils.consumeSingleLatest("total-revenue-topic");
            if (data != null) {
                ctx.json(data);
            } else {
                ctx.status(404).json(Map.of("error", "No data available"));
            }
        });
        
        // Req 9: Total expenses
        app.get("/stats/total-expenses", ctx -> {
            Map<String, Object> data = KafkaConsumerUtils.consumeSingleLatest("total-expenses-topic");
            if (data != null) {
                ctx.json(data);
            } else {
                ctx.status(404).json(Map.of("error", "No data available"));
            }
        });
        
        // Req 10: Total profit
        app.get("/stats/total-profit", ctx -> {
            Map<String, Object> data = KafkaConsumerUtils.consumeSingleLatest("total-profit-topic");
            if (data != null) {
                ctx.json(data);
            } else {
                ctx.status(404).json(Map.of("error", "No data available"));
            }
        });
        
        // Req 11: Average purchase per book
        app.get("/stats/average-purchase-per-book", ctx -> {
            List<Map<String, Object>> data = KafkaConsumerUtils.consumeLatestFromTopic(
                "average-purchase-per-book-topic", 100
            );
            ctx.json(data);
        });
        
        // Req 12: Average purchase all
        app.get("/stats/average-purchase-all", ctx -> {
            Map<String, Object> data = KafkaConsumerUtils.consumeSingleLatest("average-purchase-all-topic");
            if (data != null) {
                ctx.json(data);
            } else {
                ctx.status(404).json(Map.of("error", "No data available"));
            }
        });
        
        // Req 13: Highest profit book
        app.get("/stats/highest-profit-book", ctx -> {
            Map<String, Object> data = KafkaConsumerUtils.consumeSingleLatest("highest-profit-book-topic");
            if (data != null) {
                ctx.json(data);
            } else {
                ctx.status(404).json(Map.of("error", "No data available"));
            }
        });
        
        // Req 14: Revenue last hour
        app.get("/stats/revenue-last-hour", ctx -> {
            Map<String, Object> data = KafkaConsumerUtils.consumeSingleLatest("revenue-last-hour-topic");
            if (data != null) {
                ctx.json(data);
            } else {
                ctx.status(404).json(Map.of("error", "No data available"));
            }
        });
        
        // Req 15: Expenses last hour
        app.get("/stats/expenses-last-hour", ctx -> {
            Map<String, Object> data = KafkaConsumerUtils.consumeSingleLatest("expenses-last-hour-topic");
            if (data != null) {
                ctx.json(data);
            } else {
                ctx.status(404).json(Map.of("error", "No data available"));
            }
        });
        
        // Req 16: Profit last hour
        app.get("/stats/profit-last-hour", ctx -> {
            Map<String, Object> data = KafkaConsumerUtils.consumeSingleLatest("profit-last-hour-topic");
            if (data != null) {
                ctx.json(data);
            } else {
                ctx.status(404).json(Map.of("error", "No data available"));
            }
        });
        
        // Req 17: Highest sales country per book
        app.get("/stats/highest-sales-country-per-book", ctx -> {
            List<Map<String, Object>> data = KafkaConsumerUtils.consumeLatestFromTopic(
                "highest-sales-country-per-book-topic", 100
            );
            ctx.json(data);
        });
        
        // Summary endpoint - all stats at once
        app.get("/stats/summary", ctx -> {
            Map<String, Object> summary = new java.util.HashMap<>();
            summary.put("total_revenue", KafkaConsumerUtils.consumeSingleLatest("total-revenue-topic"));
            summary.put("total_expenses", KafkaConsumerUtils.consumeSingleLatest("total-expenses-topic"));
            summary.put("total_profit", KafkaConsumerUtils.consumeSingleLatest("total-profit-topic"));
            summary.put("highest_profit_book", KafkaConsumerUtils.consumeSingleLatest("highest-profit-book-topic"));
            summary.put("average_purchase_all", KafkaConsumerUtils.consumeSingleLatest("average-purchase-all-topic"));
            summary.put("revenue_last_hour", KafkaConsumerUtils.consumeSingleLatest("revenue-last-hour-topic"));
            ctx.json(summary);
        });
        
        System.out.println("📊 Endpoints disponíveis:");
        System.out.println("  GET /books");
        System.out.println("  GET /books/{id}");
        System.out.println("  GET /countries");
        System.out.println("  GET /countries/{id}");
        System.out.println("  GET /stats/revenue-per-book");
        System.out.println("  GET /stats/total-revenue");
        System.out.println("  GET /stats/summary");
        System.out.println("  ... (13 endpoints de estatísticas)");
    }
}
