package io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.graph

import io.prophecy.libs._
import io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.functions.PipelineInitCode._
import io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.functions.UDFs._
import io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.config.Context
import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.expressions._
import java.time._

object select_all_rows {

  def apply(context: Context, in0: DataFrame): DataFrame = {
    in0.createOrReplaceTempView("in0")
    context.spark.sql("select * from in0")
  }

}
