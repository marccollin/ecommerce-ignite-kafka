package com.example.shop.persistence;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "product_stock")
public class ProductStock {
    @Id
    private String sku;
    private int quantity;

    protected ProductStock() {}

    public ProductStock(String sku, int quantity) {
        this.sku = sku;
        this.quantity = quantity;
    }

    public String getSku() { return sku; }
    public int getQuantity() { return quantity; }
}
