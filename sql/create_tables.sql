-- =============================================================================
-- BOOKSTORE DATABASE SCHEMA
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Base Tables (Master Data)
-- -----------------------------------------------------------------------------

-- Countries table
CREATE TABLE countries(
   country_id SERIAL PRIMARY KEY,
   country_name VARCHAR(100) NOT NULL UNIQUE,
   created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Books table  
CREATE TABLE books(
   book_id SERIAL PRIMARY KEY,
   title VARCHAR(255) NOT NULL,
   author VARCHAR(255) NOT NULL,
   isbn VARCHAR(20) UNIQUE,
   genre VARCHAR(50),
   created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- -----------------------------------------------------------------------------
-- Results Tables (Kafka Streams Output)
-- -----------------------------------------------------------------------------

-- Requirement 5: Revenue per book
CREATE TABLE revenue_per_book(
   id VARCHAR(100) PRIMARY KEY,
   book_id INTEGER,
   revenue DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 6: Expenses per book
CREATE TABLE expenses_per_book(
   id VARCHAR(100) PRIMARY KEY,
   book_id INTEGER,
   expenses DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 7: Profit per book
CREATE TABLE profit_per_book(
   id VARCHAR(100) PRIMARY KEY,
   book_id INTEGER,
   profit DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 8: Total revenue
CREATE TABLE total_revenue(
   id VARCHAR(100) PRIMARY KEY,
   total_revenue DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 9: Total expenses
CREATE TABLE total_expenses(
   id VARCHAR(100) PRIMARY KEY,
   total_expenses DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 10: Total profit
CREATE TABLE total_profit(
   id VARCHAR(100) PRIMARY KEY,
   total_profit DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 11: Average purchase per book
CREATE TABLE average_purchase_per_book(
   id VARCHAR(100) PRIMARY KEY,
   book_id INTEGER,
   average_amount DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 12: Average purchase all books
CREATE TABLE average_purchase_all(
   id VARCHAR(100) PRIMARY KEY,
   average_amount DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 13: Book with highest profit
CREATE TABLE highest_profit_book(
   id VARCHAR(100) PRIMARY KEY,
   book_id INTEGER,
   profit DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 14: Total revenue last hour (windowed)
CREATE TABLE revenue_last_hour(
   id VARCHAR(100) PRIMARY KEY,
   total_revenue DECIMAL(15,2),
   window_start TIMESTAMP,
   window_end TIMESTAMP,
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 15: Total expenses last hour (windowed)
CREATE TABLE expenses_last_hour(
   id VARCHAR(100) PRIMARY KEY,
   total_expenses DECIMAL(15,2),
   window_start TIMESTAMP,
   window_end TIMESTAMP,
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 16: Total profit last hour (windowed)
CREATE TABLE profit_last_hour(
   id VARCHAR(100) PRIMARY KEY,
   total_profit DECIMAL(15,2),
   window_start TIMESTAMP,
   window_end TIMESTAMP,
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Requirement 17: Country with highest sales per book
CREATE TABLE highest_sales_country_per_book(
   id VARCHAR(100) PRIMARY KEY,
   book_id INTEGER,
   country_id INTEGER,
   sales_amount DECIMAL(15,2),
   updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- -----------------------------------------------------------------------------
-- Initial Data
-- -----------------------------------------------------------------------------

-- Insert sample countries
INSERT INTO countries (country_name) VALUES 
   ('Portugal'),
   ('Spain'),
   ('France'),
   ('Germany'),
   ('United Kingdom'),
   ('Italy'),
   ('Brazil'),
   ('United States');

-- Insert sample books
INSERT INTO books (title, author, isbn, genre) VALUES 
   ('The Pragmatic Programmer', 'Andrew Hunt', '978-0135957059', 'Technology'),
   ('Clean Code', 'Robert C. Martin', '978-0132350884', 'Technology'),
   ('Design Patterns', 'Gang of Four', '978-0201633610', 'Technology'),
   ('Refactoring', 'Martin Fowler', '978-0134757599', 'Technology'),
   ('Domain-Driven Design', 'Eric Evans', '978-0321125217', 'Technology'),
   ('The Art of Computer Programming', 'Donald Knuth', '978-0201896831', 'Technology'),
   ('Introduction to Algorithms', 'CLRS', '978-0262033848', 'Technology'),
   ('Structure and Interpretation', 'Abelson & Sussman', '978-0262510871', 'Technology'),
   ('The Mythical Man-Month', 'Fred Brooks', '978-0201835953', 'Technology'),
   ('Code Complete', 'Steve McConnell', '978-0735619678', 'Technology');
