package io.prophecy.pipelines.automationstabregpbt_v2_scalatrue00

import io.prophecy.libs._
import io.prophecy.pipelines.automationstabregpbt_v2_scalatrue00.config._
import io.prophecy.pipelines.automationstabregpbt_v2_scalatrue00.functions.UDFs._
import io.prophecy.pipelines.automationstabregpbt_v2_scalatrue00.functions.PipelineInitCode._
import io.prophecy.pipelines.automationstabregpbt_v2_scalatrue00.graph._
import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.expressions._
import java.time._

object Main {

  def apply(context: Context): Unit = {
    val df_s3_source_dataset = s3_source_dataset(context)
    create_customer_lookup(context, df_s3_source_dataset)
    val df_concat_customer_fields_with_config =
      concat_customer_fields_with_config(context, df_s3_source_dataset)
    val df_pass_through =
      pass_through(context, df_concat_customer_fields_with_config)
    val df_select_all_rows = select_all_rows(context, df_s3_source_dataset)
  }

  def main(args: Array[String]): Unit = {
    val config = ConfigurationFactoryImpl.getConfig(args)
    val spark: SparkSession = SparkSession
      .builder()
      .appName("AutomationstabregPBT_v2_scalatrue00")
      .enableHiveSupport()
      .getOrCreate()
    val context = Context(spark, config)
    spark.conf.set("prophecy.metadata.pipeline.uri",
                   "pipelines/AutomationstabregPBT_v2_scalatrue00"
    )
    spark.conf.set("spark.default.parallelism",             "4")
    spark.conf.set("spark.sql.legacy.allowUntypedScalaUDF", "true")
    registerUDFs(spark)
    MetricsCollector.instrument(spark,
                                "pipelines/AutomationstabregPBT_v2_scalatrue00"
    ) {
      apply(context)
    }
  }

}
