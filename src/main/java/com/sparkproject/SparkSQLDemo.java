package com.sparkproject;

import org.apache.spark.sql.*;
import static org.apache.spark.sql.functions.*;

public class SparkSQLDemo {

    public static void main(String[] args) {

        SparkSession spark = SparkSession.builder()
                .appName("Spark SQL Demo - Java")
                .master("local[*]")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        // Load CSV
        Dataset<Row> df = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("data/sales.csv");

        // Add computed column
        Dataset<Row> salesDF = df.withColumn("Revenue",
                col("Quantity").multiply(col("Price")));

        // Register as Temp View for SQL
        salesDF.createOrReplaceTempView("sales");

        // ─── Query 1: Total revenue ────────────────────────────────────
        System.out.println("=== Total Revenue ===");
        spark.sql("SELECT SUM(Quantity * Price) AS Total_Revenue FROM sales").show();

        // ─── Query 2: Revenue per category ────────────────────────────
        System.out.println("=== Revenue by Category ===");
        spark.sql("""
            SELECT Category,
                   COUNT(*) AS Orders,
                   SUM(Revenue) AS Total_Revenue,
                   ROUND(AVG(Price), 2) AS Avg_Price
            FROM sales
            GROUP BY Category
            ORDER BY Total_Revenue DESC
        """).show();

        // ─── Query 3: Best region ──────────────────────────────────────
        System.out.println("=== Best Performing Region ===");
        spark.sql("""
            SELECT Region, SUM(Revenue) AS Revenue
            FROM sales
            GROUP BY Region
            ORDER BY Revenue DESC
            LIMIT 1
        """).show();

        // ─── Query 4: Products above average price ─────────────────────
        System.out.println("=== Products Above Average Price ===");
        spark.sql("""
            SELECT Product, Price
            FROM sales
            WHERE Price > (SELECT AVG(Price) FROM sales)
            ORDER BY Price DESC
        """).show();

        // ─── Query 5: CASE WHEN classification ────────────────────────
        System.out.println("=== Order Size Classification ===");
        spark.sql("""
            SELECT OrderID, Product, Revenue,
                CASE
                    WHEN Revenue >= 1000 THEN 'Large'
                    WHEN Revenue >= 400  THEN 'Medium'
                    ELSE 'Small'
                END AS Order_Size
            FROM sales
            ORDER BY Revenue DESC
        """).show();

        spark.stop();
    }
}