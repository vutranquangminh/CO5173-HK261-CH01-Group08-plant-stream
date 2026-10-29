package com.plantstream;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.cassandra.CassandraAutoConfiguration;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

// Repository owns a lazy session so a database outage returns API 503 instead of preventing startup.
@SpringBootApplication(exclude = CassandraAutoConfiguration.class)
@ConfigurationPropertiesScan
public class PlantStreamApplication {

    public static void main(String[] args) {
        SpringApplication.run(PlantStreamApplication.class, args);
    }
}
