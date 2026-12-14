package org.apache.spark.streaming.kinesis

import com.amazonaws.services.kinesis.metrics.interfaces.MetricsLevel
import com.amazonaws.services.kinesis.model.Record
import org.apache.spark.streaming.kinesis.KinesisInputDStream.{
  DEFAULT_KINESIS_ENDPOINT_URL,
  DEFAULT_METRICS_ENABLED_DIMENSIONS,
  DEFAULT_STORAGE_LEVEL
}
import org.apache.spark.streaming.receiver.Receiver
import org.apache.spark.streaming.StreamingContext

import scala.reflect.ClassTag

/** Override the default behavior of [[KinesisInputDStream]] to create a
  * [[KinesisDynamoDBReceiver]].
  */
class KinesisDynamoDBInputDStream[T: ClassTag](
  ssc: StreamingContext,
  streamName: String,
  regionName: String,
  initialPosition: KinesisInitialPosition,
  checkpointAppName: String,
  messageHandler: Record => T,
  kinesisCreds: SparkAWSCredentials
) extends KinesisInputDStream[T](
      ssc,
      streamName,
      DEFAULT_KINESIS_ENDPOINT_URL,
      regionName,
      initialPosition,
      checkpointAppName,
      ssc.graph.batchDuration,
      DEFAULT_STORAGE_LEVEL,
      messageHandler,
      kinesisCreds,
      dynamoDBCreds   = None,
      cloudWatchCreds = None,
      // KCL's default (DETAILED) publishes per-shard CloudWatch metrics; a DynamoDB
      // Stream has thousands of short-lived shards, which makes that costly. Off unless
      // `spark.scylla.kcl.metricsLevel` is set to NONE, SUMMARY or DETAILED.
      KinesisDynamoDBInputDStream.metricsLevel(ssc),
      DEFAULT_METRICS_ENABLED_DIMENSIONS
    ) {

  override def getReceiver(): Receiver[T] =
    new KinesisDynamoDBReceiver(
      streamName,
      endpointUrl,
      regionName,
      initialPosition,
      checkpointAppName,
      checkpointInterval,
      DEFAULT_STORAGE_LEVEL,
      messageHandler,
      kinesisCreds,
      dynamoDBCreds,
      cloudWatchCreds,
      metricsLevel,
      metricsEnabledDimensions
    )

}

object KinesisDynamoDBInputDStream {
  val MetricsLevelConf = "spark.scylla.kcl.metricsLevel"

  private[kinesis] def metricsLevel(ssc: StreamingContext): MetricsLevel =
    ssc.sparkContext.getConf.getOption(MetricsLevelConf) match {
      case None => MetricsLevel.NONE
      case Some(value) =>
        MetricsLevel.fromName(value.trim.toUpperCase(java.util.Locale.ROOT))
    }
}
