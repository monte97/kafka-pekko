package demo.pattern2

import demo.KafkaConfig
import org.apache.avro.Schema
import org.apache.avro.generic.{GenericRecord, GenericRecordBuilder}
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}

import java.time.Duration
import java.util.Collections

object EnrichmentPipeline {

  def start(metadataSchema: Schema, enrichedSchema: Schema): Unit = {
    val enrichedProducer = new KafkaProducer[String, GenericRecord](KafkaConfig.producerProperties())

    // Thread 1: metadata consumer - populates shared state
    val metadataThread = new Thread(() => {
      val consumer = new KafkaConsumer[String, GenericRecord](KafkaConfig.consumerProperties("metadata-consumer"))
      consumer.subscribe(Collections.singletonList("sensor-metadata"))

      while (true) {
        consumer.poll(Duration.ofSeconds(1)).forEach { record =>
          val v = record.value()
          val id = v.get("sensor_id").toString
          val name = v.get("name").toString
          val location = v.get("location").toString
          val threshold = v.get("warning_threshold").asInstanceOf[Double]
          EnrichmentState.updateMetadata(id, name, location, threshold)
          println(s"[pattern2] metadata: $id -> $name")
        }
      }
    }, "metadata-consumer")
    metadataThread.setDaemon(true)
    metadataThread.start()

    // Give metadata consumer time to load seeded records
    Thread.sleep(3000)

    // Thread 2: reading consumer + enrichment + producer
    val readingThread = new Thread(() => {
      val consumer = new KafkaConsumer[String, GenericRecord](KafkaConfig.consumerProperties("reading-consumer"))
      consumer.subscribe(Collections.singletonList("sensor-data"))

      while (true) {
        consumer.poll(Duration.ofSeconds(1)).forEach { record =>
          val v = record.value()
          val sensorId = v.get("sensor_id").toString
          val temperature = v.get("temperature").asInstanceOf[Double]
          val humidity = v.get("humidity").asInstanceOf[Double]
          val timestamp = v.get("timestamp").asInstanceOf[Long]

          val (meta, isWarning) = EnrichmentState.enrich(sensorId, temperature)

          val enriched = new GenericRecordBuilder(enrichedSchema)
            .set("sensor_id", sensorId)
            .set("sensor_name", meta.map(_.name).orNull)
            .set("location", meta.map(_.location).orNull)
            .set("timestamp", timestamp)
            .set("temperature", temperature)
            .set("humidity", humidity)
            .set("is_warning", isWarning)
            .set("warning_threshold", meta.map(m => java.lang.Double.valueOf(m.warningThreshold)).orNull)
            .build()

          enrichedProducer.send(new ProducerRecord("sensor-enriched", sensorId, enriched))

          val thresholdStr = meta.map(m => f"${m.warningThreshold}%.1f").getOrElse("?")
          val status = if (isWarning) "WARNING" else "OK"
          val comp = if (isWarning) ">" else "<"
          println(f"[pattern2] enriched: $sensorId $temperature%.1fC $comp $thresholdStr%sC -> $status")
        }
      }
    }, "reading-consumer")
    readingThread.setDaemon(true)
    readingThread.start()
  }
}
