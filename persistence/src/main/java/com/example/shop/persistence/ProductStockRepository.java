package com.example.shop.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProductStockRepository extends JpaRepository<ProductStock, String> {

    @Modifying
    @Query("update ProductStock p set p.quantity = p.quantity - :qty where p.sku = :sku")
    int decrement(@Param("sku") String sku, @Param("qty") int qty);
}
