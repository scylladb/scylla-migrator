package com.scylladb.migrator.writers

import com.amazonaws.services.dynamodbv2.streamsadapter.model.RecordAdapter
import com.amazonaws.services.dynamodbv2.model.{ AttributeValue => AttributeValueV1 }
import com.scylladb.migrator.AttributeValueUtils
import com.scylladb.migrator.config.{
  AWSCredentials,
  SourceSettings,
  StreamChangesSetting,
  TargetSettings
}
import org.apache.logging.log4j.LogManager
import org.apache.spark.HashPartitioner
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.streaming.StreamingContext
import org.apache.spark.streaming.kinesis.{
  KinesisDynamoDBInputDStream,
  KinesisInitialPositions,
  KinesisInputDStream,
  SparkAWSCredentials
}
import org.apache.spark.util.LongAccumulator
import com.scylladb.migrator.DynamoUtils
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException
import software.amazon.awssdk.services.dynamodb.model.{
  AttributeValue => AttributeValueV2,
  DeleteItemRequest,
  ProvisionedThroughputExceededException,
  PutItemRequest,
  RequestLimitExceededException,
  TableDescription
}

import java.security.MessageDigest
import java.time.Instant
import java.util
import java.util.{ Base64, Date }
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters._
import scala.util.{ Try, Using }

object DynamoStreamReplication {
  val log = LogManager.getLogger("com.scylladb.migrator.writers.DynamoStreamReplication")

  type DynamoItem = util.Map[String, AttributeValueV1]

  /** Tag on a [[DynamoItem]] telling [[run]] how to apply it against the target.
    *
    * Replaces the pre-existing in-band marker `_dynamo_op_type` column whose collision surface was
    * silent: any source row containing an attribute literally named `_dynamo_op_type` with a
    * boolean value had its operation silently flipped (put <-> delete) on replay. An out-of-band
    * tag eliminates that class of bug entirely and is the defining structural change of this review
    * cycle (cross-model review finding LOGIC-1, escalated to CRITICAL).
    */
  sealed trait OpType
  object OpType {
    case object Put extends OpType
    case object Delete extends OpType
  }

  /** One element of the streaming RDD flowing into [[run]]: a decoded source item tagged with the
    * DynamoDB operation that produced it.
    *
    *   - `item` is the post-image for `Put` and the key-only image for `Delete`. The DDB-streams
    *     path emits `NewImage ++ Keys` for puts and `Keys` for deletes; the Kinesis JSON path does
    *     the same. Neither ever contains an out-of-band marker attribute anymore.
    *   - `op` is inspected exactly once inside [[run]] to decide `PutItemRequest` vs
    *     `DeleteItemRequest`; no further branching downstream.
    *
    * Represented as a `case class` (not a bare tuple) so that pattern matches are self-documenting
    * (`case StreamChange(item, OpType.Put) =>` reads as English) and future fields (e.g. source
    * sequence number, approximateCreationDateTime) have an obvious place to live.
    */
  final case class StreamChange(item: DynamoItem, op: OpType)

  /** Per-migrator-run counters.
    *
    * Instantiate ONCE and reuse across every streaming micro-batch — `LongAccumulator`s are
    * registered with the `SparkContext` in their constructor, and the context retains those
    * registrations for the life of the driver. Creating a new accumulator inside `foreachRDD` would
    * silently leak metadata (OOM after days of streaming). This class makes the correct
    * "construct-once" pattern the only ergonomic option for `createDStream` callers.
    */
  private[writers] final class Metrics(spark: SparkSession) {
    val putCount: LongAccumulator =
      spark.sparkContext.longAccumulator("migrator.putCount")
    val deleteCount: LongAccumulator =
      spark.sparkContext.longAccumulator("migrator.deleteCount")
    val droppedRecordsCount: LongAccumulator =
      spark.sparkContext.longAccumulator("migrator.droppedRecords")
    val supersededCount: LongAccumulator =
      spark.sparkContext.longAccumulator("migrator.supersededChanges")
    val rejectedWriteCount: LongAccumulator =
      spark.sparkContext.longAccumulator("migrator.rejectedWrites")
  }

  /** Apply a stream of decoded source changes to the target DynamoDB table within a Spark
    * micro-batch. Invoked from [[createDStream]]'s `foreachRDD` on every batch.
    *
    * The `metrics` parameter is pre-constructed by the caller (not allocated here) by design.
    * [[Metrics]]'s constructor registers three [[org.apache.spark.util.LongAccumulator]]s with the
    * `SparkContext`, and the context retains those registrations for the life of the driver.
    * Constructing a fresh [[Metrics]] inside every micro-batch would silently leak accumulator
    * metadata — on the default 5-second batch interval that is ~17k leaked accumulators per day,
    * eventually OOM-ing the driver. Requiring callers to supply a [[Metrics]] they constructed once
    * per [[createDStream]] invocation enforces the "construct-once, reuse-every-batch" pattern
    * structurally: there is no convenience overload that accepts fewer arguments and silently leaks
    * on every call. (Finding ARCH-4 of the cross-model review — the previous 4-arg overload encoded
    * this invariant only in prose, which is fragile to future test or refactor changes.)
    *
    * Within a batch, only the latest change to each target item is applied. "Latest" is the
    * position in `msgs`: the receiver stores records in the order each shard returned them, and all
    * changes to one item come from the same shard, so a later partition (or a later offset in the
    * same partition) holds the newer change. After that reduction every remaining change touches a
    * distinct item, so the writes are spread over all the executor cores and run concurrently.
    * Batches still run one at a time, which keeps the order across batches. (Previously each
    * receiver block was written by one task, one item at a time, so the write rate was capped by
    * the handful of blocks a batch holds, not by the cluster size.)
    */
  private[writers] def run(
    msgs: RDD[Option[StreamChange]],
    target: TargetSettings.DynamoDBLike,
    renamesMap: Map[String, String],
    targetTableDesc: TableDescription,
    metrics: Metrics
  )(implicit spark: SparkSession): Unit = {
    val putCount = metrics.putCount
    val deleteCount = metrics.deleteCount
    val supersededCount = metrics.supersededCount
    val rejectedCount = metrics.rejectedWriteCount
    val keyAttributeNames = targetTableDesc.keySchema.asScala.map(_.attributeName).toSet

    // Nothing to write in most batches of a quiet stream: don't schedule a shuffle for them.
    val inputCount =
      msgs.mapPartitions(changes => Iterator.single(changes.count(_.isDefined).toLong)).sum().toLong
    if (inputCount == 0L) {
      log.debug("No changes to apply")
      return
    }
    val appliedBefore = putCount.sum + deleteCount.sum

    // Sized from the batch: up to 4 partitions per core, so that the core held by the receiver and
    // uneven hashing don't leave a few tasks running after the rest of the batch is done, but never
    // more than one partition per MinChangesPerPartition changes.
    val maxPartitions = 4 * math.max(1, spark.sparkContext.defaultParallelism)
    val partitioner = new HashPartitioner(
      math.max(
        1,
        math
          .min(
            maxPartitions.toLong,
            (inputCount + MinChangesPerPartition - 1) / MinChangesPerPartition
          )
          .toInt
      )
    )

    val latestPerItem = msgs
      .mapPartitionsWithIndex { (partitionIndex, changes) =>
        changes.flatMap(_.iterator).zipWithIndex.map { case (change, offset) =>
          val position = (partitionIndex.toLong << 32) | offset.toLong
          // A change without a complete key is never merged with another one.
          val itemKey = targetKey(change.item, renamesMap, keyAttributeNames).toRight(position)
          itemKey -> (position -> change)
        }
      }
      .reduceByKey(
        partitioner,
        (a: (Long, StreamChange), b: (Long, StreamChange)) => if (a._1 >= b._1) a else b
      )

    latestPerItem.foreachPartition { partition =>
      if (partition.nonEmpty) {
        withTargetClient(target) { client =>
          partition.foreach { case (_, (_, StreamChange(item, op))) =>
            val itemConverted = item.asScala.map { case (k, v) =>
              k -> AttributeValueUtils.fromV1(v)
            }.asJava
            op match {
              case OpType.Put =>
                putCount.add(1)
                val finalItem = itemConverted.asScala.map { case (key, value) =>
                  renamesMap.getOrElse(key, key) -> value
                }.asJava
                withRetries(s"put item into ${target.table}", rejectedCount) {
                  client.putItem(
                    PutItemRequest.builder().tableName(target.table).item(finalItem).build()
                  )
                  ()
                }
              case OpType.Delete =>
                deleteCount.add(1)
                val keyToDelete = itemConverted.asScala
                  .map { case (key, value) => renamesMap.getOrElse(key, key) -> value }
                  .filter { case (key, _) => keyAttributeNames.contains(key) }
                  .asJava
                withRetries(s"delete item from ${target.table}", rejectedCount) {
                  client.deleteItem(
                    DeleteItemRequest.builder().tableName(target.table).key(keyToDelete).build()
                  )
                  ()
                }
            }
          }
        }
      }
    }

    // Input minus output, computed here on the driver rather than in a transformation, where Spark
    // would count a retried or speculative task again. (The put/delete counters are updated in an
    // action, which Spark counts once per task.) Changes without a complete key are never merged,
    // so every change that is not applied was superseded by a later one.
    supersededCount.add(inputCount - (putCount.sum + deleteCount.sum - appliedBefore))

    if (putCount.value > 0 || deleteCount.value > 0) {
      log.info(
        s"""
           |Changes to be applied:
           |  - ${putCount.value} items to UPSERT
           |  - ${deleteCount.value} items to DELETE
           |  - ${metrics.droppedRecordsCount.value} Kinesis records dropped by deserialization (lifetime total)
           |  - ${metrics.rejectedWriteCount.value} changes rejected by the target and skipped (lifetime total)
           |  - ${supersededCount.value} changes skipped because a later change to the same item was in the same batch (lifetime total)
           |""".stripMargin
      )
    } else {
      // Demoted from INFO to DEBUG because with a 5s batch interval a quiet stream would otherwise
      // print this line thousands of times per day, drowning out real signal.
      log.debug("No changes to apply")
    }
  }

  /** Fewer changes than this per partition don't justify another task. */
  private val MinChangesPerPartition = 50

  /** About 4 minutes of backoff in total (the delay grows to a cap), so a short outage of the
    * target doesn't stop the migrator.
    */
  private val MaxWriteAttempts = 15
  private val MaxRetryDelayMs = 30000L

  /** Error codes of a rejection that concerns one item only. Other 4xx errors (access denied,
    * expired credentials, missing table, ...) reject every write, so they stop the migrator.
    */
  private val PerItemErrorCodes =
    Set("ValidationException", "ItemCollectionSizeLimitExceededException")

  private def isPerItemError(e: DynamoDbException): Boolean =
    Option(e.awsErrorDetails).flatMap(d => Option(d.errorCode)).exists(PerItemErrorCodes.contains)

  /** Run one write, retrying with exponential backoff (and jitter) when the target throttles it, is
    * briefly unavailable, or can't be reached (`SdkClientException`: connection reset or refused,
    * timeout acquiring a connection). The SDK retries a few times by itself.
    *
    * What happens when a write still fails:
    *   - the target rejected that item for a reason that retrying can't change
    *     (`ValidationException`: item over 400 KB, a value the target refuses): it is logged,
    *     counted in `rejected` and skipped, so one bad item doesn't stop the replication;
    *   - any other error (access denied, expired credentials, missing table, ...) affects every
    *     write: the exception is rethrown and the migrator fails;
    *   - the retries ran out on a transient error: the exception is rethrown and the migrator
    *     fails. That does NOT guarantee the change is replayed on restart: the receiver checkpoints
    *     the sequence numbers it has stored, not the ones that have been applied, so a change from
    *     a failed batch may already be checkpointed.
    */
  private def withRetries(what: String, rejected: LongAccumulator)(f: => Unit): Unit = {
    var attempt = 1
    var done = false
    while (!done)
      try {
        f
        done = true
      } catch {
        case e: Exception if attempt < MaxWriteAttempts && isTransient(e) =>
          val delayMs = math.min(MaxRetryDelayMs, 100L << math.min(attempt, 20)) + scala.util.Random
            .nextInt(100)
          log.warn(
            s"Failed to $what (attempt $attempt/$MaxWriteAttempts): ${e.getMessage}; retrying in $delayMs ms"
          )
          Thread.sleep(delayMs)
          attempt += 1
        case e: DynamoDbException if isPerItemError(e) =>
          rejected.add(1)
          log.error(s"The target rejected a write; skipping this change. Failed to $what", e)
          done = true
        case e: Exception =>
          log.error(s"Failed to $what", e)
          throw e
      }
  }

  /** Throttling, server-side errors, and client-side errors such as connection failures. */
  private def isTransient(e: Exception): Boolean = e match {
    case d: DynamoDbException =>
      d.isInstanceOf[ProvisionedThroughputExceededException] ||
      d.isInstanceOf[RequestLimitExceededException] ||
      d.isThrottlingException ||
      d.statusCode >= 500
    case _: SdkClientException => true
    case _                     => false
  }

  /** The target item a change applies to: its key attributes (after renames), sorted by name, each
    * value tagged with its type. `None` if the change lacks one of the key attributes.
    */
  private def targetKey(
    item: DynamoItem,
    renamesMap: Map[String, String],
    keyAttributeNames: Set[String]
  ): Option[List[(String, String)]] = {
    val parts = item.asScala.toList.flatMap { case (name, value) =>
      val renamed = renamesMap.getOrElse(name, name)
      if (!keyAttributeNames.contains(renamed)) None
      else
        Option(value.getS)
          .map("S:" + _)
          .orElse(
            Option(value.getN)
              .map(n => "N:" + new java.math.BigDecimal(n).stripTrailingZeros.toPlainString)
          )
          .orElse(Option(value.getB).map { b =>
            val bytes = new Array[Byte](b.remaining)
            b.duplicate().get(bytes)
            "B:" + Base64.getEncoder.encodeToString(bytes)
          })
          .map(renamed -> _)
    }
    if (parts.size == keyAttributeNames.size) Some(parts.sortBy(_._1)) else None
  }

  /** One client per target per executor JVM, shared by all the tasks and batches it runs, instead
    * of one per partition per batch (which also churned through ephemeral ports: "Cannot assign
    * requested address"). Not used with `assumeRole` credentials, because those are temporary and
    * resolved when the client is built.
    */
  private lazy val targetClients = {
    val clients = new ConcurrentHashMap[TargetSettings.DynamoDBLike, DynamoDbClient]()
    Runtime.getRuntime.addShutdownHook(new Thread(() => {
      clients.values.asScala.foreach(c => Try(c.close()))
      clients.clear()
    }))
    clients
  }

  private def buildTargetClient(target: TargetSettings.DynamoDBLike): DynamoDbClient =
    DynamoUtils.buildDynamoClient(
      target.endpoint,
      target.finalCredentials.map(_.toProvider),
      target.region,
      DynamoUtils.removeConsumedCapacityInterceptors(target.removeConsumedCapacity),
      target.alternatorSettings,
      // One connection per core that can write at the same time, with the SDK's default (50) as a
      // floor; a pool smaller than the task count makes tasks time out acquiring a connection.
      maxConnectionsDefault = Some(math.max(50, Runtime.getRuntime.availableProcessors))
    )

  private def withTargetClient[A](target: TargetSettings.DynamoDBLike)(f: DynamoDbClient => A): A =
    if (target.credentials.exists(_.assumeRole.isDefined))
      Using.resource(buildTargetClient(target))(f)
    else
      f(
        targetClients
          .computeIfAbsent(target, (t: TargetSettings.DynamoDBLike) => buildTargetClient(t))
      )

  /** Build the streaming DStream that replays source changes into `target` once the initial
    * snapshot has completed. Dispatches on [[TargetSettings.DynamoDB.streamChanges]]:
    *
    *   - [[StreamChangesSetting.DynamoDBStreams]] — consume the source table's DynamoDB Stream via
    *     our custom `KinesisDynamoDBInputDStream` + `RecordAdapter`.
    *   - [[StreamChangesSetting.KinesisDataStreams]] — consume a pre-existing Kinesis Data Stream
    *     via Spark's built-in `KinesisInputDStream` with a JSON `messageHandler`. (This is Option A
    *     of the design plan: lean on Spark's production-grade receiver rather than forking it.)
    *   - [[StreamChangesSetting.Disabled]] — unreachable in practice (`AlternatorMigrator` guards);
    *     logged and skipped.
    *
    * Both branches emit `RDD[Option[StreamChange]]` tagged with a typed [[OpType]], so the shared
    * [[run]] method applies them identically without ever inspecting user-controlled attribute
    * names.
    *
    * @param snapshotStartTime
    *   Recorded by `AlternatorMigrator` immediately before the snapshot scan. Used as the Kinesis
    *   `AT_TIMESTAMP` default so writes that arrive during a multi-hour snapshot are still replayed
    *   from the start of the snapshot window — the single most important reason users pick Kinesis
    *   over DDB Streams.
    */
  def createDStream(
    spark: SparkSession,
    streamingContext: StreamingContext,
    src: SourceSettings.DynamoDB,
    target: TargetSettings.DynamoDBLike,
    targetTableDesc: TableDescription,
    renamesMap: Map[String, String],
    snapshotStartTime: Instant
  ): Unit = {
    // Deliberately untyped: `SparkAWSCredentials` (the trait) is `private[kinesis]` in
    // Spark 4.x, so user code can't name it. The companion object is still reachable,
    // though, so we let type inference carry the value through.
    val kinesisCreds =
      src.credentials
        .map { case AWSCredentials(accessKey, secretKey, maybeAssumeRole) =>
          val builder =
            SparkAWSCredentials.builder
              .basicCredentials(accessKey, secretKey)
          for (assumeRole <- maybeAssumeRole)
            builder.stsCredentials(assumeRole.arn, assumeRole.getSessionName)
          builder.build()
        }
        .getOrElse(SparkAWSCredentials.builder.build())

    target.streamChanges match {
      case StreamChangesSetting.Disabled =>
        // Unreachable in the normal flow: AlternatorMigrator only calls createDStream when
        // streamChanges is enabled. If it ever does happen, logging is safer than throwing.
        log.warn("createDStream invoked with streamChanges=Disabled; skipping DStream wiring")

      case StreamChangesSetting.DynamoDBStreams =>
        val ddbAppName = defaultCheckpointAppName(src, StreamChangesSetting.DynamoDBStreams)
        log.warn(
          s"Using deterministic KCL application (checkpoint) name '$ddbAppName'. Two operator " +
            "consequences: (1) on restart the migrator resumes from prior KCL leases instead of " +
            "replaying from TrimHorizon; (2) if two migrators consume the same source table " +
            s"'${src.table}' concurrently (e.g. fan-out to two targets), they share this lease " +
            "table and KCL splits shard ownership — each target sees only half the changes. The " +
            "DDB-streams path does not currently expose an appName override; use Kinesis Data " +
            "Streams (which does) for concurrent-migrator fan-out."
        )
        val metrics = new Metrics(spark)
        new KinesisDynamoDBInputDStream(
          streamingContext,
          streamName        = src.table,
          regionName        = src.region.orNull,
          initialPosition   = new KinesisInitialPositions.TrimHorizon,
          checkpointAppName = ddbAppName,
          messageHandler = {
            case recAdapter: RecordAdapter =>
              val rec = recAdapter.getInternalObject
              val newMap: DynamoItem = new util.HashMap[String, AttributeValueV1]()

              if (rec.getDynamodb.getNewImage ne null) {
                newMap.putAll(rec.getDynamodb.getNewImage)
              }

              newMap.putAll(rec.getDynamodb.getKeys)

              val op =
                rec.getEventName match {
                  case "INSERT" | "MODIFY" => OpType.Put
                  case "REMOVE"            => OpType.Delete
                }
              Some(StreamChange(newMap, op))

            case _ => None
          },
          kinesisCreds = kinesisCreds
        ).foreachRDD { msgs =>
          run(msgs, target, renamesMap, targetTableDesc, metrics)(spark)
        }

      case kinesis: StreamChangesSetting.KinesisDataStreams =>
        val initialPosition = kinesis.initialTimestamp match {
          case Some(ts) =>
            log.info(s"Kinesis initial position: AT_TIMESTAMP=$ts (from config)")
            new KinesisInitialPositions.AtTimestamp(Date.from(ts))
          case None =>
            log.info(
              s"Kinesis initial position: AT_TIMESTAMP=$snapshotStartTime " +
                "(defaulted to snapshot start time)"
            )
            new KinesisInitialPositions.AtTimestamp(Date.from(snapshotStartTime))
        }

        val appName = kinesis.appName.getOrElse(defaultCheckpointAppName(src, kinesis))
        log.info(s"Kinesis KCL application (checkpoint) name: $appName")

        val metrics = new Metrics(spark)
        // The message handler runs on the receivers, so Spark serializes it; capture only the
        // accumulator (Metrics itself is not Serializable).
        val droppedRecordsCount = metrics.droppedRecordsCount

        // Option A's defining choice: use Spark's built-in KinesisInputDStream rather than a
        // custom receiver. We buildWithMessageHandler so the DStream element type is already
        // the internal `Option[StreamChange]` shape `run` expects — no second map is needed.
        // `checkpointInterval` is intentionally omitted: the Spark builder defaults it to the
        // streaming context's batch duration, which is the correct and most common choice.
        // `StreamingContext.graph.batchDuration` is `private[streaming]`, so we can't read it
        // from user code to pass it back in explicitly anyway.
        // `streamName` must be the bare stream-name segment, not the full ARN: Spark forwards
        // this string verbatim to KCL 1.x `DescribeStream`, whose service-side `StreamName`
        // parameter is validated against `[a-zA-Z0-9_.-]{1,128}` and rejects anything containing
        // `:` or `/` (i.e. an ARN). The full ARN is still used for
        // `EnableKinesisStreamingDestination` in `DynamoUtils`, which requires an ARN.
        KinesisInputDStream.builder
          .streamingContext(streamingContext)
          .streamName(kinesis.arnName)
          .regionName(src.region.orNull)
          .initialPosition(initialPosition)
          .checkpointAppName(appName)
          .kinesisCredentials(kinesisCreds)
          .buildWithMessageHandler { rec =>
            // Count silent drops so a stream full of malformed KDS payloads surfaces in the
            // per-batch log line instead of vanishing into the void.
            val parsed = KinesisJsonDeserializer.parseRecord(rec)
            if (parsed.isEmpty) droppedRecordsCount.add(1)
            parsed
          }
          .foreachRDD { msgs =>
            run(msgs, target, renamesMap, targetTableDesc, metrics)(spark)
          }
    }
  }

  /** Deterministic KCL application / lease-table name shared by both streaming paths.
    *
    *   - DDB-streams path: `migrator_<src.table>`. No per-destination disambiguation is possible
    *     because a DDB table has a single stream and the migrator does not support fanning out to
    *     multiple targets via DDB-streams anyway (KCL would split shards across migrators).
    *   - Kinesis path: `migrator_<src.table>_<arn-hash-8>`. Two migrators fanning out the same
    *     source table to two different targets via two different Kinesis destinations each get
    *     their own lease table (DDB supports up to 2 Kinesis destinations per source table). The
    *     hash is a SHA-256 prefix of the stream ARN so it collides only at a 2^-32 rate — good
    *     enough for a handful of destinations and still readable in logs. When a deterministic app
    *     name is inconvenient the user can override via `streamChanges.appName`.
    *
    * Changed in the previous release from `s"migrator_${src.table}_${System.currentTimeMillis()}"`
    * to the deterministic forms above. Consequences:
    *
    *   - Restart resumes from prior KCL leases rather than replaying from the beginning —
    *     particularly important for Kinesis where the retention window can be a year.
    *   - Old `_<millis>` lease tables are orphaned after the upgrade — they continue to bill in
    *     DynamoDB and must be deleted manually. Documented in stream-changes.rst.
    */
  private[migrator] def defaultCheckpointAppName(
    src: SourceSettings.DynamoDB,
    streaming: StreamChangesSetting
  ): String = streaming match {
    case k: StreamChangesSetting.KinesisDataStreams =>
      s"migrator_${src.table}_${shortHash(k.streamArn)}"
    case _ =>
      s"migrator_${src.table}"
  }

  /** First 8 hex chars of SHA-256(`input`). Deterministic across JVMs and platforms, so two
    * migrators that pick up the same config at different times compute the same lease-table name.
    */
  private def shortHash(input: String): String = {
    val digest = MessageDigest
      .getInstance("SHA-256")
      .digest(input.getBytes("UTF-8"))
    digest.take(4).map("%02x".format(_)).mkString
  }
}
