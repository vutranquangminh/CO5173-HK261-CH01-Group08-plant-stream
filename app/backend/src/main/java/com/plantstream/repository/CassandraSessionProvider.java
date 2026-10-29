package com.plantstream.repository;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.*;
import com.plantstream.config.CassandraProperties;
import jakarta.annotation.PreDestroy;
import java.net.InetSocketAddress;
import java.time.Duration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="app.data-source",havingValue="cassandra",matchIfMissing=true)
public class CassandraSessionProvider {
    private final CassandraProperties properties;
    private CqlSession session;
    public CassandraSessionProvider(CassandraProperties properties) { this.properties = properties; }
    public synchronized CqlSession get() {
        if (session == null) {
            session = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(properties.host(), properties.port()))
                .withLocalDatacenter(properties.localDatacenter())
                .withConfigLoader(DriverConfigLoader.programmaticBuilder()
                    .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(3))
                    .withDuration(DefaultDriverOption.CONNECTION_CONNECT_TIMEOUT, Duration.ofSeconds(3))
                    .withDuration(DefaultDriverOption.CONNECTION_INIT_QUERY_TIMEOUT, Duration.ofSeconds(3))
                    .withInt(DefaultDriverOption.NETTY_IO_SIZE, 2)
                    .withInt(DefaultDriverOption.NETTY_ADMIN_SIZE, 1).build())
                .build();
        }
        return session;
    }
    @PreDestroy
    public synchronized void close() { if (session != null) session.close(); }
}
