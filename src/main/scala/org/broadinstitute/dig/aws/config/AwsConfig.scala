package org.broadinstitute.dig.aws.config

import java.io.File

import org.json4s.{CustomSerializer, DefaultFormats, Formats, JString, JValue}
import org.json4s.jackson.Serialization.read

import scala.io.Source
import scala.util.Try

/** AWS configuration settings. */
final case class AwsConfig(
  project: String,
  genomeBuild: GenomeBuild,
  input: S3Config,
  output: S3Config,
  bioindex: S3Config,
  emr: EmrConfig,
  runs: RdsConfig,
  portal: RdsConfig
)

final case class GenomeBuild(value: String)

/** Companion object used for loading configuration files. */
object AwsConfig {
  implicit val formats: Formats = DefaultFormats ++ EmrConfig.customSerializers ++ Seq(GenomeBuildSerializer)

  /** Custom JSON serializers needed for parsing JSON. */
  val customSerializers: Seq[CustomSerializer[_]] = EmrConfig.customSerializers ++ Seq(GenomeBuildSerializer)

  /** Load a JSON file and parse it. */
  def load(file: File): Try[AwsConfig] = Try {
    val source   = Source.fromFile(file)
    val settings = read[AwsConfig](source.mkString)

    source.close
    settings
  }

  /** Load a JSON from a resource and parse it. */
  def loadFromResource(resource: String): Try[AwsConfig] = Try {
    val source = Source.fromResource(resource)
    val settings = read[AwsConfig](source.mkString)

    settings
  }

  val GRCh37: GenomeBuild = GenomeBuild("GRCh37")
  val GRCh38: GenomeBuild = GenomeBuild("GRCh38")

  val deserialize: PartialFunction[JValue, GenomeBuild] = {
    case JString(value) => value match {
      case GRCh37.value => GRCh37
      case GRCh38.value => GRCh38
    }
  }

  val serialize: PartialFunction[Any, JValue] = {
    case GenomeBuild(value) => JString(value)
  }

  case object GenomeBuildSerializer extends CustomSerializer[GenomeBuild](format => deserialize -> serialize)
}
