package com.example.shop.stock;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/products")
public class PurchaseController {

    public record PurchaseRequest(int quantity) {}

    private final PurchaseService service;

    public PurchaseController(PurchaseService service) {
        this.service = service;
    }

    @GetMapping("/{sku}/stock")
    ResponseEntity<Map<String, Object>> stock(@PathVariable String sku) {
        Integer s = service.stockOf(sku);
        return s == null ? ResponseEntity.notFound().build()
                : ResponseEntity.ok(Map.of("sku", sku, "stock", s));
    }

    @PostMapping("/{sku}/purchase")
    ResponseEntity<Map<String, Object>> purchase(@PathVariable String sku, @RequestBody PurchaseRequest req) {
        if (req.quantity() <= 0) {
            return ResponseEntity.badRequest().body(Map.of("error", "quantity doit être > 0"));
        }
        try {
            int remaining = service.purchase(sku, req.quantity());
            return ResponseEntity.ok(Map.of("sku", sku, "remaining", remaining));
        } catch (PurchaseService.OutOfStockException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", e.getMessage()));
        }
    }
}
