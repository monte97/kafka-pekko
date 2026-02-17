package demo

import demo.pattern1.QueueProducer
import demo.pattern2.EnrichmentPipeline
import org.apache.avro.Schema
import org.apache.avro.generic.{GenericRecord, GenericRecordBuilder}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors

object Main {

  val sensorReadingSchema: Schema = new Schema.Parser().parse(
    """{
      |  "type": "record",
      |  "name": "SensorReading",
      |  "namespace": "demo.sensors",
      |  "fields": [
      |    {"name": "sensor_id", "type": "string"},
      |    {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
      |    {"name": "temperature", "type": "double"},
      |    {"name": "humidity", "type": "double"},
      |    {"name": "location", "type": ["null", "string"], "default": null}
      |  ]
      |}""".stripMargin)

  val sensorMetadataSchema: Schema = new Schema.Parser().parse(
    """{
      |  "type": "record",
      |  "name": "SensorMetadata",
      |  "namespace": "demo.metadata",
      |  "fields": [
      |    {"name": "sensor_id", "type": "string"},
      |    {"name": "name", "type": "string"},
      |    {"name": "location", "type": "string"},
      |    {"name": "warning_threshold", "type": "double"}
      |  ]
      |}""".stripMargin)

  val enrichedReadingSchema: Schema = new Schema.Parser().parse(
    """{
      |  "type": "record",
      |  "name": "EnrichedReading",
      |  "namespace": "demo.enriched",
      |  "fields": [
      |    {"name": "sensor_id", "type": "string"},
      |    {"name": "sensor_name", "type": ["null", "string"], "default": null},
      |    {"name": "location", "type": ["null", "string"], "default": null},
      |    {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
      |    {"name": "temperature", "type": "double"},
      |    {"name": "humidity", "type": "double"},
      |    {"name": "is_warning", "type": "boolean"},
      |    {"name": "warning_threshold", "type": ["null", "double"], "default": null}
      |  ]
      |}""".stripMargin)

  def main(args: Array[String]): Unit = {
    val mode = sys.env.getOrElse("MODE", "run")
    println(s"[main] Starting in mode=$mode (broker=${KafkaConfig.broker})")

    mode match {
      case "seed" => seed()
      case "run"  => run()
      case other  =>
        println(s"[main] Unknown MODE: $other (expected seed|run)")
        sys.exit(1)
    }
  }

  private def seed(): Unit = {
    val producer = new KafkaProducer[String, GenericRecord](KafkaConfig.producerProperties())

    val sensors = Seq(
      ("sensor-A1", "North Warehouse", "warehouse-north", 25.0),
      ("sensor-B2", "South Warehouse", "warehouse-south", 26.0),
      ("sensor-C3", "Outdoor", "outdoor", 28.0)
    )

    sensors.foreach { case (id, name, location, threshold) =>
      val record = new GenericRecordBuilder(sensorMetadataSchema)
        .set("sensor_id", id)
        .set("name", name)
        .set("location", location)
        .set("warning_threshold", threshold)
        .build()
      producer.send(new ProducerRecord("sensor-metadata", id, record)).get()
      println(s"[seed] $id: $name (threshold ${threshold}C)")
    }

    producer.close()
    println("[seed] Done")
  }

  private def run(): Unit = {
    ActorSystem[Nothing](
      Behaviors.setup[Nothing] { context =>
        implicit val system: ActorSystem[Nothing] = context.system

        // Pattern 1: Source.queue producer with sensor actors
        QueueProducer.start(sensorReadingSchema, context)

        // Pattern 2: Consumer threads + shared state enrichment
        EnrichmentPipeline.start(sensorMetadataSchema, enrichedReadingSchema)

        println("[main] All patterns started. Press Ctrl+C to stop.")
        Behaviors.empty
      },
      "pekko-patterns"
    )
  }
}
