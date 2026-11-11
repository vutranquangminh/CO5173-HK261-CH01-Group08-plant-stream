package com.plantstream.config;
import org.springframework.boot.context.properties.ConfigurationProperties;
@ConfigurationProperties(prefix="app.cassandra")
public record CassandraProperties(String host, int port, String localDatacenter) {}
