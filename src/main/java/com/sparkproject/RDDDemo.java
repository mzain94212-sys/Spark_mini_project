package com.sparkproject;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Arrays;
import java.util.List;

public class RDDDemo {

    public static void main(String[] args) {

        // ─── 1. Setup ──────────────────────────────────────────────────
        SparkConf conf = new SparkConf()
                .setAppName("Java RDD Demo")
                .setMaster("local[*]");

        JavaSparkContext sc = new JavaSparkContext(conf);
        sc.setLogLevel("ERROR");

        // ─── 2. Create RDD from List ───────────────────────────────────
        List<Integer> numbers = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        JavaRDD<Integer> numRDD = sc.parallelize(numbers, 2); // 2 partitions

        // ─── 3. Transformations (Lazy) ─────────────────────────────────
        JavaRDD<Integer> evenRDD   = numRDD.filter(n -> n % 2 == 0);
        JavaRDD<Integer> squareRDD = evenRDD.map(n -> n * n);

        System.out.println("Even squares: " + squareRDD.collect());
        // Output: [4, 16, 36, 64, 100]

        // ─── 4. Reduce Action ──────────────────────────────────────────
        int total = numRDD.reduce(Integer::sum);
        System.out.println("Sum of 1-10: " + total); // 55

        // ─── 5. Word Count using PairRDD ───────────────────────────────
        List<String> lines = Arrays.asList(
                "spark is fast",
                "spark is easy",
                "java spark is powerful",
                "spark runs everywhere"
        );

        JavaRDD<String> textRDD = sc.parallelize(lines);

        JavaPairRDD<String, Integer> wordCounts = textRDD
                .flatMap(line -> Arrays.asList(line.split(" ")).iterator()) // split words
                .mapToPair(word -> new Tuple2<>(word, 1))                   // (word, 1)
                .reduceByKey(Integer::sum);                                  // count

        System.out.println("\n=== Word Count ===");
        wordCounts
                .sortByKey()
                .collect()
                .forEach(t -> System.out.println(t._1() + " -> " + t._2()));

        // ─── 6. Read from CSV file ─────────────────────────────────────
        JavaRDD<String> fileRDD = sc.textFile("data/sales.csv");

        long lineCount = fileRDD.count();
        System.out.println("\nTotal lines in CSV (incl. header): " + lineCount);

        // Skip header, extract Category column (index 2)
        JavaRDD<String> categories = fileRDD
                .filter(line -> !line.startsWith("OrderID")) // skip header
                .map(line -> line.split(",")[2]);             // get Category

        System.out.println("Distinct Categories: " + categories.distinct().collect());

        sc.stop();
    }
}