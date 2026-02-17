package demo.pattern2

import java.util.concurrent.ConcurrentHashMap

case class SensorMeta(name: String, location: String, warningThreshold: Double)

object EnrichmentState {
  private val metadata = new ConcurrentHashMap[String, SensorMeta]()

  def updateMetadata(sensorId: String, name: String, location: String, threshold: Double): Unit = {
    metadata.put(sensorId, SensorMeta(name, location, threshold))
  }

  def enrich(sensorId: String, temperature: Double): (Option[SensorMeta], Boolean) = {
    val meta = Option(metadata.get(sensorId))
    val isWarning = meta.exists(m => temperature > m.warningThreshold)
    (meta, isWarning)
  }
}
