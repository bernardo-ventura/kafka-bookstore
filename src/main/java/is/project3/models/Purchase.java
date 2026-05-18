package is.project3.models;

public class Purchase {
    private int bookId;
    private double price;
    private int units;
    private long timestamp;

    public Purchase() {}

    public Purchase(int bookId, double price, int units, long timestamp) {
        this.bookId = bookId;
        this.price = price;
        this.units = units;
        this.timestamp = timestamp;
    }

    public int getBookId() {
        return bookId;
    }

    public void setBookId(int bookId) {
        this.bookId = bookId;
    }

    public double getPrice() {
        return price;
    }

    public void setPrice(double price) {
        this.price = price;
    }

    public int getUnits() {
        return units;
    }

    public void setUnits(int units) {
        this.units = units;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public double getTotalAmount() {
        return price * units;
    }

    @Override
    public String toString() {
        return "Purchase{" +
                "bookId=" + bookId +
                ", price=" + price +
                ", units=" + units +
                ", timestamp=" + timestamp +
                ", totalAmount=" + getTotalAmount() +
                '}';
    }
}
