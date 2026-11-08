package vn.edu.hcmut.plantstream.simulator;

import java.io.IOException;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Publishes to Kafka with the idempotent producer: a retried send is never written twice, so duplicates found by
 * the correctness check come from processing, not from ingestion.
 */
final class KafkaSink implements Sink {
  private final KafkaProducer<String, String> producer;
  private final AtomicReference<Exception> failure = new AtomicReference<>();

  KafkaSink(String bootstrap) {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    // Topics are never auto-created: fail within seconds when one is missing instead of blocking for a minute.
    props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "15000");
    props.put(ProducerConfig.LINGER_MS_CONFIG, "5");
    producer = new KafkaProducer<>(props);
  }

  @Override
  public boolean send(String topic, String key, String value) {
    rethrow();
    producer.send(new ProducerRecord<>(topic, key, value), (metadata, error) -> {
      if (error != null) {
        failure.compareAndSet(null, error);
      }
    });
    return true;
  }

  @Override
  public void flush() throws IOException {
    producer.flush();
    rethrow();
  }

  @Override
  public void close() {
    producer.close(Duration.ofSeconds(10));
  }

  private void rethrow() {
    Exception error = failure.get();
    if (error != null) {
      throw new IllegalStateException("Kafka send failed: " + error.getMessage(), error);
    }
  }
}
