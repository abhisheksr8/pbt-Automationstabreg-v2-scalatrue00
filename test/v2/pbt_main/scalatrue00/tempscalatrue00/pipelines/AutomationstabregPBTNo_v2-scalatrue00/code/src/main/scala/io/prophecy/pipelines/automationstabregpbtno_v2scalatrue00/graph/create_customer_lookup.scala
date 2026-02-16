package io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.graph

import io.prophecy.libs._
import io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.config.Context
import io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.functions.UDFs._
import io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.functions.PipelineInitCode._
import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.expressions._
import java.time._

object create_customer_lookup {

  def apply(context: Context, in0: DataFrame): Unit =
    createLookup("LookupTest",
                 in0,
                 context.spark,
                 List("customer_id", "email"),
                 "country_code"
    )

}
