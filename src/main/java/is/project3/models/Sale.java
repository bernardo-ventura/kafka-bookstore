package is.project3.models;

public class Sale {
    private int bookId;
    private double price;
    private int units;
    private int countryId;
    private long timestamp;

    public Sale() {}

    public Sale(int bookId, double price, int units, int countryId, long timestamp) {
        this.bookId = bookId;
        this.price = price;
        this.units = units;
        this.countryId = countryId;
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

    public int getCountryId() {
        return countryId;
    }

    public void setCountryId(int countryId) {
        this.countryId = countryId;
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
        return "Sale{" +
                "bookId=" + bookId +
                ", price=" + price +
                ", units=" + units +
                ", countryId=" + countryId +
                ", timestamp=" + timestamp +
                ", totalAmount=" + getTotalAmount() +
                '}';
    }
}
