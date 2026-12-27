/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark;

import java.util.List;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.catalyst.expressions.Literal$;
import org.apache.spark.sql.types.ArrayType$;
import org.apache.spark.sql.types.BinaryType$;
import org.apache.spark.sql.types.BooleanType$;
import org.apache.spark.sql.types.ByteType$;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DateType$;
import org.apache.spark.sql.types.DecimalType$;
import org.apache.spark.sql.types.DoubleType$;
import org.apache.spark.sql.types.EdgeInterpolationAlgorithm;
import org.apache.spark.sql.types.EdgeInterpolationAlgorithm.SPHERICAL$;
import org.apache.spark.sql.types.FloatType$;
import org.apache.spark.sql.types.GeographyType$;
import org.apache.spark.sql.types.GeometryType$;
import org.apache.spark.sql.types.IntegerType$;
import org.apache.spark.sql.types.LongType$;
import org.apache.spark.sql.types.MapType$;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.NullType$;
import org.apache.spark.sql.types.ShortType$;
import org.apache.spark.sql.types.StringType$;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType$;
import org.apache.spark.sql.types.TimestampNTZType$;
import org.apache.spark.sql.types.TimestampType$;
import org.apache.spark.sql.types.VariantType$;

class TypeToSparkType extends TypeUtil.SchemaVisitor<DataType> {
  TypeToSparkType() {}

  public static final String METADATA_COL_ATTR_KEY = "__metadata_col";

  // Spark's only edge-interpolation algorithm.
  private static final EdgeInterpolationAlgorithm SPARK_SPHERICAL = SPHERICAL$.MODULE$;

  @Override
  public DataType schema(Schema schema, DataType structType) {
    return structType;
  }

  @Override
  public DataType struct(Types.StructType struct, List<DataType> fieldResults) {
    List<Types.NestedField> fields = struct.fields();

    List<StructField> sparkFields = Lists.newArrayListWithExpectedSize(fieldResults.size());
    for (int i = 0; i < fields.size(); i += 1) {
      Types.NestedField field = fields.get(i);
      DataType type = fieldResults.get(i);
      Metadata metadata = fieldMetadata(field.fieldId());
      StructField sparkField =
          StructField.apply(field.name(), type, field.isOptional(), metadata)
              .withId(Integer.toString(field.fieldId()));
      if (field.doc() != null) {
        sparkField = sparkField.withComment(field.doc());
      }

      // Convert both write and initial default values to Spark SQL string literal representations
      // on the StructField metadata
      if (field.writeDefault() != null) {
        Object writeDefault = SparkUtil.internalToSpark(field.type(), field.writeDefault());
        sparkField =
            sparkField.withCurrentDefaultValue(Literal$.MODULE$.create(writeDefault, type).sql());
      }

      if (field.initialDefault() != null) {
        Object initialDefault = SparkUtil.internalToSpark(field.type(), field.initialDefault());
        sparkField =
            sparkField.withExistenceDefaultValue(
                Literal$.MODULE$.create(initialDefault, type).sql());
      }

      sparkFields.add(sparkField);
    }

    return StructType$.MODULE$.apply(sparkFields);
  }

  @Override
  public DataType field(Types.NestedField field, DataType fieldResult) {
    return fieldResult;
  }

  @Override
  public DataType list(Types.ListType list, DataType elementResult) {
    return ArrayType$.MODULE$.apply(elementResult, list.isElementOptional());
  }

  @Override
  public DataType map(Types.MapType map, DataType keyResult, DataType valueResult) {
    return MapType$.MODULE$.apply(keyResult, valueResult, map.isValueOptional());
  }

  @Override
  public DataType variant(Types.VariantType variant) {
    return VariantType$.MODULE$;
  }

  @Override
  public DataType primitive(Type.PrimitiveType primitive) {
    switch (primitive.typeId()) {
      case BOOLEAN:
        return BooleanType$.MODULE$;
      case INTEGER:
        return IntegerType$.MODULE$;
      case LONG:
        return LongType$.MODULE$;
      case FLOAT:
        return FloatType$.MODULE$;
      case DOUBLE:
        return DoubleType$.MODULE$;
      case DATE:
        return DateType$.MODULE$;
      case TIME:
        throw new UnsupportedOperationException("Spark does not support time fields");
      case TIMESTAMP:
        Types.TimestampType ts = (Types.TimestampType) primitive;
        if (ts.shouldAdjustToUTC()) {
          return TimestampType$.MODULE$;
        } else {
          return TimestampNTZType$.MODULE$;
        }
      case STRING:
        return StringType$.MODULE$;
      case UUID:
        // use String
        return StringType$.MODULE$;
      case FIXED:
        return BinaryType$.MODULE$;
      case BINARY:
        return BinaryType$.MODULE$;
      case GEOMETRY:
        return geometryType((Types.GeometryType) primitive);
      case GEOGRAPHY:
        return geographyType((Types.GeographyType) primitive);
      case DECIMAL:
        Types.DecimalType decimal = (Types.DecimalType) primitive;
        return DecimalType$.MODULE$.apply(decimal.precision(), decimal.scale());
      case UNKNOWN:
        return NullType$.MODULE$;
      case VECTOR:
        // Spark has no fixed-size array; the dimension is enforced when writing
        Types.VectorType vector = (Types.VectorType) primitive;
        return ArrayType$.MODULE$.apply(vectorElementType(vector.elementType()), false);
      default:
        throw new UnsupportedOperationException(
            "Cannot convert unsupported type to Spark: " + primitive);
    }
  }

  static DataType vectorElementType(Types.VectorType.ElementType elementType) {
    switch (elementType) {
      case INT8:
        return ByteType$.MODULE$;
      case INT16:
        return ShortType$.MODULE$;
      case INT32:
        return IntegerType$.MODULE$;
      case INT64:
        return LongType$.MODULE$;
      case FLOAT16:
      case FLOAT32:
        // float16 is widened to float
        return FloatType$.MODULE$;
      case FLOAT64:
        return DoubleType$.MODULE$;
      default:
        throw new UnsupportedOperationException("Unsupported vector element type: " + elementType);
    }
  }

  private DataType geometryType(Types.GeometryType geometry) {
    // The spec lets a geometry CRS be any string identifying a CRS, but Spark recognizes only a
    // fixed set; a CRS Spark cannot resolve throws SparkIllegalArgumentException (an
    // IllegalArgumentException).
    return GeometryType$.MODULE$.apply(geometry.crs());
  }

  private DataType geographyType(Types.GeographyType geography) {
    // The spec requires a geography CRS to be geographic; Spark recognizes only OGC:CRS84, so any
    // other CRS throws SparkIllegalArgumentException (an IllegalArgumentException).
    return GeographyType$.MODULE$.apply(geography.crs(), convertAlgorithm(geography.algorithm()));
  }

  // Translates Iceberg's edge-interpolation algorithm to Spark's. Spark supports only the spherical
  // algorithm (the Iceberg default); every other algorithm is rejected with a clear error. Shared
  // with PruneColumnsWithoutReordering, which compares algorithms across the two type systems.
  static EdgeInterpolationAlgorithm convertAlgorithm(EdgeAlgorithm algorithm) {
    switch (algorithm) {
      case SPHERICAL:
        return SPARK_SPHERICAL;
      default:
        throw new UnsupportedOperationException(
            "Spark does not support geography edge algorithm: " + algorithm);
    }
  }

  private Metadata fieldMetadata(int fieldId) {
    if (MetadataColumns.metadataFieldIds().contains(fieldId)) {
      return new MetadataBuilder().putBoolean(METADATA_COL_ATTR_KEY, true).build();
    }

    return Metadata.empty();
  }
}
