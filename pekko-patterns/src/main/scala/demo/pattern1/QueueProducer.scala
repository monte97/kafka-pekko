package demo.pattern1

import demo.KafkaConfig
import org.apache.avro.Schema
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord, RecordMetadata}
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.ActorContext
import org.apache.pekko.stream.OverflowStrategy
import org.apache.pekko.stream.scaladsl.{Keep, Sink, Source}

import scala.concurrent.Promise

object QueueProducer {

  def start(schema: Schema, context: ActorContext[Nothing])(implicit system: ActorSystem[Nothing]): Unit = {
    import system.executionContext

    val producer = new KafkaProducer[String, GenericRecord](KafkaConfig.producerProperties())

    val (queue, done) = Source
      .queue[ProducerRecord[String, GenericRecord]](100, OverflowStrategy.dropHead)
      .mapAsync(4) { record =>
        val promise = Promise[RecordMetadata]()
        producer.send(record, (metadata: RecordMetadata, exception: Exception) => {
          if (exception != null) promise.failure(exception)
          else promise.success(metadata)
        })
        promise.future
      }
      .toMat(Sink.ignore)(Keep.both)
      .run()

    println("[pattern1] Source.queue started (buffer=100, dropHead)")

    // Spawn sensor actors that feed the queue
    val sensorIds = Seq("sensor-A1", "sensor-B2", "sensor-C3")
    sensorIds.foreach { id =>
      context.spawn(SensorActor(id, queue, schema), s"sensor-$id")
    }

    done.onComplete { result =>
      println(s"[pattern1] Stream completed: $result")
    }
  }
}
