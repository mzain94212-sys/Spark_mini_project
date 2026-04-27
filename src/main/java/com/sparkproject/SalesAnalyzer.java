package com.sparkproject;

import org.apache.spark.sql.*;
import org.apache.spark.sql.types.*;
import static org.apache.spark.sql.functions.*;

public class SalesAnalyzer {

    public static void main(String[] args) {

        // ─── 1. Create Spark Session ───────────────────────────────────
        SparkSession spark = SparkSession.builder()
                .appName("Java Sales Analyzer")
                .master("local[*]")           // use all CPU cores locally
                .config("spark.sql.shuffle.partitions", "4")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR"); // suppress verbose logs

        System.out.println("✅ Spark Session Started: " + spark.version());

        // ─── 2. Define Schema Explicitly ──────────────────────────────
        StructType schema = new StructType()
                .add("OrderID",  DataTypes.IntegerType,  false)
                .add("Product",  DataTypes.StringType,   false)
                .add("Category", DataTypes.StringType,   false)
                .add("Quantity", DataTypes.IntegerType,  false)
                .add("Price",    DataTypes.DoubleType,   false)
                .add("Region",   DataTypes.StringType,   false);

        // ─── 3. Load CSV ───────────────────────────────────────────────
        Dataset<Row> df = spark.read()
                .option("header", "true")
                .schema(schema)
                .csv("data/sales.csv");

        System.out.println("\n=== RAW DATA ===");
        df.show();
        df.printSchema();

        System.out.println("Total Records: " + df.count());

        // ─── 4. Add Revenue Column (Transformation) ────────────────────
        Dataset<Row> dfWithRevenue = df
                .withColumn("Revenue", col("Quantity").multiply(col("Price")));

        System.out.println("\n=== DATA WITH REVENUE ===");
        dfWithRevenue.show();

        // ─── 5. Revenue by Category ────────────────────────────────────
        System.out.println("\n=== Total Revenue by Category ===");
        dfWithRevenue
                .groupBy("Category")
                .agg(
                    sum("Revenue").alias("Total_Revenue"),
                    count("OrderID").alias("Total_Orders")
                )
                .orderBy(desc("Total_Revenue"))
                .show();

        // ─── 6. Sales Performance by Region ───────────────────────────
        System.out.println("\n=== Sales by Region ===");
        dfWithRevenue
                .groupBy("Region")
                .agg(
                    count("OrderID").alias("Orders"),
                    sum("Revenue").alias("Total_Revenue"),
                    avg("Price").alias("Avg_Price"),
                    sum("Quantity").alias("Total_Units_Sold")
                )
                .orderBy(desc("Total_Revenue"))
                .show();

        // ─── 7. Filter — High Value Orders (Revenue > 500) ────────────
        System.out.println("\n=== High Value Orders (Revenue > 500) ===");
        dfWithRevenue
                .filter(col("Revenue").gt(500))
                .select("OrderID", "Product", "Quantity", "Price", "Revenue")
                .orderBy(desc("Revenue"))
                .show();

        // ─── 8. Top 3 Products by Revenue ─────────────────────────────
        System.out.println("\n=== Top 3 Products by Revenue ===");
        dfWithRevenue
                .groupBy("Product")
                .agg(sum("Revenue").alias("Revenue"))
                .orderBy(desc("Revenue"))
                .limit(3)
                .show();

        // ─── 9. Save Output as Parquet ─────────────────────────────────
        dfWithRevenue
                .write()
                .mode(SaveMode.Overwrite)
                .parquet("output/sales_parquet");

        // Save as CSV too
        dfWithRevenue
                .coalesce(1)              // merge to single file
                .write()
                .mode(SaveMode.Overwrite)
                .option("header", "true")
                .csv("output/sales_csv");

        System.out.println("\n✅ Output saved to output/ folder");

        spark.stop();
    }
}