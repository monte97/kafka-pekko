package demo

import io.apicurio.registry.resolver.config.SchemaResolverConfig
import io.apicurio.registry.serde.avro.AvroKafkaDeserializer
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.common.serialization.StringDeserializer

import java.time.Duration
import java.util.{Collections, Properties, UUID}

object StreamConsumer {
  def main(args: Array[String]): Unit = {
    val broker = sys.env.getOrElse("KAFKA_BROKER", "localhost:9092")
    val registryUrl = sys.env.getOrElse("SCHEMA_REGISTRY_URL", "http://localhost:8081/apis/registry/v2")
    val topic = "sensor-data"

    val props = new Properties()
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker)
    props.put(ConsumerConfig.CLIENT_ID_CONFIG, "scala-consumer-" + UUID.randomUUID())
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "scala-demo-group")
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[AvroKafkaDeserializer[_]].getName)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    props.put(SchemaResolverConfig.REGISTRY_URL, registryUrl)

    val consumer = new KafkaConsumer[String, GenericRecord](props)
    consumer.subscribe(Collections.singletonList(topic))

    println(s"[scala-consumer] Listening on topic '$topic' (broker=$broker, registry=$registryUrl)")

    var count = 0
    while (true) {
      consumer.poll(Duration.ofSeconds(5)).forEach { record =>
        count += 1
        val v = record.value()
        val sensor = v.get("sensor_id")
        val temp = v.get("temperature")
        val humidity = v.get("humidity")
        val location = v.get("location")
        val ts = v.get("timestamp")
        println(f"[scala-consumer] #$count | sensor=$sensor temp=${temp}C humidity=${humidity}%% location=$location time=$ts")
      }
    }
  }
}
