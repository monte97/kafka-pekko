package demo.pattern1

import org.apache.avro.Schema
import org.apache.avro.generic.{GenericRecord, GenericRecordBuilder}
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.pekko.actor.typed.Behavior
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.stream.scaladsl.SourceQueueWithComplete

import scala.concurrent.duration._
import scala.util.Random

object SensorActor {
  sealed trait Command
  private case object Tick extends Command

  def apply(
    sensorId: String,
    queue: SourceQueueWithComplete[ProducerRecord[String, GenericRecord]],
    schema: Schema
  ): Behavior[Command] = Behaviors.setup { _ =>
    Behaviors.withTimers { timers =>
      timers.startTimerWithFixedDelay(Tick, 3.seconds)

      var temperature = 20.0 + Random.nextDouble() * 5

      Behaviors.receiveMessage {
        case Tick =>
          temperature += (Random.nextDouble() - 0.5) * 2
          val temp = math.round(temperature * 10.0) / 10.0
          val humidity = math.round((40 + Random.nextDouble() * 30) * 10.0) / 10.0

          val record = new GenericRecordBuilder(schema)
            .set("sensor_id", sensorId)
            .set("timestamp", System.currentTimeMillis())
            .set("temperature", temp)
            .set("humidity", humidity)
            .set("location", null)
            .build()

          queue.offer(new ProducerRecord("sensor-data", sensorId, record))
          println(s"[pattern1] $sensorId -> ${temp}C (queued)")
          Behaviors.same
      }
    }
  }
}
