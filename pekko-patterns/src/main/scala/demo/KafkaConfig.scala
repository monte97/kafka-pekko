package demo

import io.apicurio.registry.resolver.config.SchemaResolverConfig
import io.apicurio.registry.serde.avro.{AvroKafkaDeserializer, AvroKafkaSerializer}
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}

import java.util.{Properties, UUID}

object KafkaConfig {
  val broker: String = sys.env.getOrElse("KAFKA_BROKER", "localhost:9092")
  val registryUrl: String = sys.env.getOrElse("SCHEMA_REGISTRY_URL", "http://localhost:8081/apis/registry/v2")

  def producerProperties(): Properties = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[AvroKafkaSerializer[_]].getName)
    props.put(SchemaResolverConfig.REGISTRY_URL, registryUrl)
    props.put(SchemaResolverConfig.AUTO_REGISTER_ARTIFACT, "true")
    props
  }

  def consumerProperties(groupId: String): Properties = {
    val props = new Properties()
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker)
    props.put(ConsumerConfig.CLIENT_ID_CONFIG, s"pekko-$groupId-${UUID.randomUUID()}")
    props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[AvroKafkaDeserializer[_]].getName)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    props.put(SchemaResolverConfig.REGISTRY_URL, registryUrl)
    props
  }
}
