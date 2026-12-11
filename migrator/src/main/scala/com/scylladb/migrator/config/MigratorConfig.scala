package com.scylladb.migrator.config

import cats.implicits._
import com.datastax.spark.connector.rdd.partitioner.dht.{ BigIntToken, LongToken, Token }
import com.scylladb.migrator.PathIO
import io.circe.generic.extras.Configuration
import io.circe.generic.extras.semiauto.deriveConfiguredDecoder
import io.circe.syntax._
import io.circe.yaml.parser
import io.circe.{ Decoder, DecodingFailure, Encoder, Error, Json, JsonObject }
import org.apache.hadoop.conf.{ Configuration => HadoopConfiguration }

case class MigratorConfig(
  source: SourceSettings,
  target: TargetSettings,
  renames: Option[List[Rename]],
  savepoints: Savepoints = Savepoints.Default,
  skipTokenRanges: Option[Set[(Token[_], Token[_])]],
  skipSegments: Option[Set[Int]],
  skipParquetFiles: Option[Set[String]],
  validation: Option[Validation]
) {
  def render: String = MigratorConfig.yamlPrinter.pretty(this.asJson)
  def renderRedacted: String =
    MigratorConfig.yamlPrinter.pretty(MigratorConfig.redactSecrets(this.asJson))
  override def toString: String = renderRedacted

  def getRenamesOrNil: List[Rename] = renames.getOrElse(Nil)

  /** The list of renames modelled as a Map from the old column name to the new column name */
  lazy val renamesMap: Map[String, String] =
    getRenamesOrNil.map(rename => rename.from -> rename.to).toMap.withDefault(identity)

  def getSkipTokenRangesOrEmptySet: Set[(Token[_], Token[_])] = skipTokenRanges.getOrElse(Set.empty)

  def getSkipParquetFilesOrEmptySet: Set[String] = skipParquetFiles.getOrElse(Set.empty)

}
object MigratorConfig {
  // Aerospike's declared bin order determines its DataFrame column order on reload.
  private val yamlPrinter = io.circe.yaml.Printer.spaces2.copy(preserveOrder = true)
  private[migrator] val RedactedValue = "<redacted>"
  implicit val config: Configuration = Configuration.default.withDefaults

  implicit val tokenEncoder: Encoder[Token[_]] = Encoder.instance {
    case LongToken(value)   => Json.obj("type" := "long", "value" := value)
    case BigIntToken(value) => Json.obj("type" := "bigint", "value" := value)
  }

  implicit val tokenDecoder: Decoder[Token[_]] = Decoder.instance { cursor =>
    for {
      tpe <- cursor.get[String]("type")
      result <- tpe match {
                  case "long"    => cursor.get[Long]("value").map(LongToken(_))
                  case "bigint"  => cursor.get[BigInt]("value").map(BigIntToken(_))
                  case otherwise => Left(DecodingFailure(s"Unknown token type '$otherwise'", Nil))
                }
    } yield result
  }

  implicit val migratorConfigDecoder: Decoder[MigratorConfig] =
    Decoder.instance { cursor =>
      deriveConfiguredDecoder[MigratorConfig].apply(cursor).flatMap { decoded =>
        val savepointsProvided = cursor.downField("savepoints").success.isDefined
        // Backend-neutral: each `SourceSettings` subtype declares its own capability via
        // `supportsSavepoints`. Adding a new non-resumable source does not require editing
        // this decoder.
        val savepointsRequired = decoded.source.supportsSavepoints

        val savepointErrors =
          if (savepointsRequired) Savepoints.validate(decoded.savepoints) else Nil

        if (savepointErrors.nonEmpty)
          Left(
            DecodingFailure(
              s"Invalid savepoints configuration: ${savepointErrors.mkString(" ")}",
              cursor.history
            )
          )
        else if (!savepointsProvided && savepointsRequired)
          Left(
            DecodingFailure(
              "Missing required field: savepoints. This field is optional only for sources " +
                "that do not support savepoints.",
              cursor.history
            )
          )
        else if (
          decoded.savepoints.resolvedTarget.isInstanceOf[SavepointTarget.TargetTable] &&
          !decoded.target.isInstanceOf[TargetSettings.Scylla]
        )
          Left(
            DecodingFailure(
              "savepoints.target.type: target-table is supported only when target.type is 'scylla'.",
              cursor.history
            )
          )
        else {
          (decoded.source, decoded.target) match {
            case (_: SourceSettings.Alternator, t: TargetSettings.DynamoDBLike)
                if t.streamChanges.isEnabled =>
              Left(
                DecodingFailure(
                  "'streamChanges' streaming replication is not supported when the source is an Alternator table. " +
                    "Scylla Alternator does not support DynamoDB Streams or AWS-side Kinesis publishing from the source.",
                  cursor.history
                )
              )
            case (_: SourceSettings.Alternator, _: TargetSettings.DynamoDBS3Export) =>
              Left(
                DecodingFailure(
                  "A source of type 'alternator' is not supported with target type 'dynamodb-s3-export'. " +
                    "DynamoDB S3 export output is only supported when the source is AWS DynamoDB.",
                  cursor.history
                )
              )
            case (s: SourceSettings.DynamoDBS3Export, t: TargetSettings.DynamoDBLike) =>
              t.streamChanges match {
                // The live table's existing DynamoDB Stream is read from TrimHorizon, which
                // covers the export only while exportTime is within the stream's 24h retention;
                // AlternatorMigrator checks that at run time.
                case StreamChangesSetting.DynamoDBStreams if s.streamSource.isEmpty =>
                  Left(
                    DecodingFailure(
                      "When the source is dynamodb-s3-export and target streamChanges uses DynamoDB Streams, " +
                        "`source.streamSource` must be set to the live DynamoDB table whose stream should be replayed. " +
                        "See docs/source/stream-changes.rst.",
                      cursor.history
                    )
                  )
                case _: StreamChangesSetting.KinesisDataStreams if s.streamSource.isEmpty =>
                  Left(
                    DecodingFailure(
                      "When the source is dynamodb-s3-export and target streamChanges uses Kinesis, " +
                        "`source.streamSource` must be set to the live DynamoDB table whose changes should be replayed. " +
                        "See docs/source/stream-changes.rst.",
                      cursor.history
                    )
                  )
                case _ =>
                  Right(decoded)
              }
            case _ => Right(decoded)
          }
        }
      }
    }

  implicit val migratorConfigEncoder: Encoder[MigratorConfig] =
    Encoder.instance { migratorConfig =>
      // Mirror of the decoder: sources that do not support savepoints omit the field on
      // round-trip rather than emitting an unused block.
      val savepointsField =
        if (migratorConfig.source.supportsSavepoints)
          List("savepoints" -> migratorConfig.savepoints.asJson)
        else Nil

      Json.obj(
        (
          List(
            "source"  -> migratorConfig.source.asJson,
            "target"  -> migratorConfig.target.asJson,
            "renames" -> migratorConfig.renames.asJson
          ) ++ savepointsField ++ List(
            "skipTokenRanges"  -> migratorConfig.skipTokenRanges.asJson,
            "skipSegments"     -> migratorConfig.skipSegments.asJson,
            "skipParquetFiles" -> migratorConfig.skipParquetFiles.asJson,
            "validation"       -> migratorConfig.validation.asJson
          )
        ): _*
      )
    }

  private def shouldRedactValue(key: String, value: Json): Boolean =
    value.isString && (SensitiveKeys
      .isSensitiveKey(key) || key == "where")

  private[migrator] def redactSecrets(json: Json): Json =
    json.arrayOrObject(
      json,
      arr => Json.fromValues(arr.map(redactSecrets)),
      obj =>
        Json.fromJsonObject(
          obj.toIterable.foldLeft(JsonObject.empty) { case (acc, (key, value)) =>
            val updatedValue =
              if (shouldRedactValue(key, value))
                Json.fromString(RedactedValue)
              else
                redactSecrets(value)
            acc.add(key, updatedValue)
          }
        )
    )

  def loadFrom(path: String): MigratorConfig =
    loadFrom(path, None)

  def loadFrom(path: String, hadoopConfiguration: HadoopConfiguration): MigratorConfig =
    loadFrom(path, Some(hadoopConfiguration))

  private def loadFrom(
    path: String,
    hadoopConfiguration: Option[HadoopConfiguration]
  ): MigratorConfig = {
    val configData = PathIO.forPath(path, hadoopConfiguration).readUtf8(path)

    loadFromString(configData)
  }

  def loadFromString(configData: String): MigratorConfig =
    parser
      .parse(configData)
      .leftWiden[Error]
      .flatMap(_.as[MigratorConfig])
      .valueOr(throw _)
}
