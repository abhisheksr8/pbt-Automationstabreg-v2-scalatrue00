package io.prophecy.pipelines.automationstabregpbtno_v2scalatrue00.config

import pureconfig._
import pureconfig.generic.ProductHint
import io.prophecy.libs._

case class Config(
  var c_string:  String = "string$$%^&*#@",
  var c_int:     Int = 65530,
  var c_boolean: Boolean = true
) extends ConfigBase
