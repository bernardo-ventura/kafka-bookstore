package is.project3.cli;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Scanner;

/**
 * Admin CLI for Bookstore management
 * Allows adding countries, books, and viewing statistics
 */
public class AdminCLI {
    
    private static final String API_BASE_URL = "http://localhost:7000";
    private static final HttpClient httpClient = HttpClient.newHttpClient();
    private static final Gson gson = new Gson();
    private static final Scanner scanner = new Scanner(System.in);
    
    public static void main(String[] args) {
        System.out.println("╔════════════════════════════════════════╗");
        System.out.println("║    BOOKSTORE ADMIN PANEL              ║");
        System.out.println("╚════════════════════════════════════════╝");
        System.out.println();
        
        while (true) {
            showMenu();
            System.out.print("\n➤ Escolha uma opção: ");
            
            int option;
            try {
                option = Integer.parseInt(scanner.nextLine());
            } catch (NumberFormatException e) {
                System.out.println("❌ Opção inválida!\n");
                continue;
            }
            
            System.out.println();
            
            switch (option) {
                case 1:
                    addCountry();
                    break;
                case 2:
                    listCountries();
                    break;
                case 3:
                    addBook();
                    break;
                case 4:
                    listBooks();
                    break;
                case 5:
                    viewStatistics();
                    break;
                case 0:
                    System.out.println("👋 Até logo!");
                    return;
                default:
                    System.out.println("❌ Opção inválida!\n");
            }
            
            System.out.println("\n" + "─".repeat(50));
        }
    }
    
    private static void showMenu() {
        System.out.println("┌────────────────────────────────────────┐");
        System.out.println("│  1. 🌍 Adicionar País                 │");
        System.out.println("│  2. 📋 Listar Países                  │");
        System.out.println("│  3. 📚 Adicionar Livro                │");
        System.out.println("│  4. 📖 Listar Livros                  │");
        System.out.println("│  5. 📊 Ver Estatísticas               │");
        System.out.println("│  0. 🚪 Sair                           │");
        System.out.println("└────────────────────────────────────────┘");
    }
    
    private static void addCountry() {
        System.out.println("🌍 ADICIONAR PAÍS");
        System.out.print("Nome do país: ");
        String countryName = scanner.nextLine().trim();
        
        if (countryName.isEmpty()) {
            System.out.println("❌ Nome não pode ser vazio!");
            return;
        }
        
        try {
            Map<String, String> body = new HashMap<>();
            body.put("country_name", countryName);
            
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(API_BASE_URL + "/countries"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(gson.toJson(body)))
                .build();
            
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            
            if (response.statusCode() == 201) {
                System.out.println("✅ País adicionado com sucesso!");
            } else {
                System.out.println("❌ Erro ao adicionar país: " + response.body());
            }
            
        } catch (Exception e) {
            System.out.println("❌ Erro de conexão: " + e.getMessage());
        }
    }
    
    private static void listCountries() {
        System.out.println("📋 LISTA DE PAÍSES\n");
        
        try {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(API_BASE_URL + "/countries"))
                .GET()
                .build();
            
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            
            if (response.statusCode() == 200) {
                List<Map<String, Object>> countries = gson.fromJson(
                    response.body(),
                    new TypeToken<List<Map<String, Object>>>(){}.getType()
                );
                
                if (countries.isEmpty()) {
                    System.out.println("Nenhum país cadastrado.");
                } else {
                    System.out.println("┌─────┬──────────────────────────┐");
                    System.out.println("│ ID  │ Nome                     │");
                    System.out.println("├─────┼──────────────────────────┤");
                    for (Map<String, Object> country : countries) {
                        System.out.printf("│ %-3.0f │ %-24s │%n",
                            ((Number) country.get("country_id")).doubleValue(),
                            country.get("country_name"));
                    }
                    System.out.println("└─────┴──────────────────────────┘");
                    System.out.println("Total: " + countries.size() + " países");
                }
            } else {
                System.out.println("❌ Erro ao buscar países");
            }
            
        } catch (Exception e) {
            System.out.println("❌ Erro de conexão: " + e.getMessage());
        }
    }
    
    private static void addBook() {
        System.out.println("📚 ADICIONAR LIVRO");
        
        System.out.print("Título: ");
        String title = scanner.nextLine().trim();
        if (title.isEmpty()) {
            System.out.println("❌ Título não pode ser vazio!");
            return;
        }
        
        System.out.print("Autor: ");
        String author = scanner.nextLine().trim();
        if (author.isEmpty()) {
            System.out.println("❌ Autor não pode ser vazio!");
            return;
        }
        
        System.out.print("ISBN (opcional): ");
        String isbn = scanner.nextLine().trim();
        
        System.out.print("Gênero (opcional): ");
        String genre = scanner.nextLine().trim();
        
        try {
            Map<String, String> body = new HashMap<>();
            body.put("title", title);
            body.put("author", author);
            body.put("isbn", isbn.isEmpty() ? null : isbn);
            body.put("genre", genre.isEmpty() ? "General" : genre);
            
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(API_BASE_URL + "/books"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(gson.toJson(body)))
                .build();
            
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            
            if (response.statusCode() == 201) {
                System.out.println("✅ Livro adicionado com sucesso!");
            } else {
                System.out.println("❌ Erro ao adicionar livro: " + response.body());
            }
            
        } catch (Exception e) {
            System.out.println("❌ Erro de conexão: " + e.getMessage());
        }
    }
    
    private static void listBooks() {
        System.out.println("📖 LISTA DE LIVROS\n");
        
        try {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(API_BASE_URL + "/books"))
                .GET()
                .build();
            
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            
            if (response.statusCode() == 200) {
                List<Map<String, Object>> books = gson.fromJson(
                    response.body(),
                    new TypeToken<List<Map<String, Object>>>(){}.getType()
                );
                
                if (books.isEmpty()) {
                    System.out.println("Nenhum livro cadastrado.");
                } else {
                    for (Map<String, Object> book : books) {
                        System.out.println("─".repeat(50));
                        System.out.printf("📘 ID: %.0f%n", ((Number) book.get("book_id")).doubleValue());
                        System.out.println("   Título: " + book.get("title"));
                        System.out.println("   Autor: " + book.get("author"));
                        System.out.println("   ISBN: " + (book.get("isbn") != null ? book.get("isbn") : "N/A"));
                        System.out.println("   Gênero: " + (book.get("genre") != null ? book.get("genre") : "N/A"));
                    }
                    System.out.println("─".repeat(50));
                    System.out.println("Total: " + books.size() + " livros");
                }
            } else {
                System.out.println("❌ Erro ao buscar livros");
            }
            
        } catch (Exception e) {
            System.out.println("❌ Erro de conexão: " + e.getMessage());
        }
    }
    
    private static void viewStatistics() {
        System.out.println("📊 ESTATÍSTICAS\n");
        System.out.println("Escolha uma estatística:");
        System.out.println("  1. Receita Total");
        System.out.println("  2. Despesas Total");
        System.out.println("  3. Lucro Total");
        System.out.println("  4. Receita por Livro");
        System.out.println("  5. Livro com Maior Lucro");
        System.out.println("  6. Resumo Geral");
        System.out.print("\n➤ Opção: ");
        
        int option;
        try {
            option = Integer.parseInt(scanner.nextLine());
        } catch (NumberFormatException e) {
            System.out.println("❌ Opção inválida!");
            return;
        }
        
        System.out.println();
        
        try {
            String endpoint = switch (option) {
                case 1 -> "/stats/total-revenue";
                case 2 -> "/stats/total-expenses";
                case 3 -> "/stats/total-profit";
                case 4 -> "/stats/revenue-per-book";
                case 5 -> "/stats/highest-profit-book";
                case 6 -> "/stats/summary";
                default -> null;
            };
            
            if (endpoint == null) {
                System.out.println("❌ Opção inválida!");
                return;
            }
            
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(API_BASE_URL + endpoint))
                .GET()
                .build();
            
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            
            if (response.statusCode() == 200) {
                System.out.println("Resultado:");
                System.out.println(gson.toJson(gson.fromJson(response.body(), Object.class)));
            } else {
                System.out.println("❌ Erro ao buscar estatísticas");
            }
            
        } catch (Exception e) {
            System.out.println("❌ Erro de conexão: " + e.getMessage());
        }
    }
}
