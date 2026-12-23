// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
#include "koladata/operators/schema.h"

#include <memory>
#include <optional>
#include <utility>

#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/status_macros.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/memory/frame.h"
#include "arolla/qexpr/eval_context.h"
#include "arolla/qexpr/operators.h"
#include "arolla/qtype/optional_qtype.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/typed_slot.h"
#include "arolla/util/text.h"
#include "koladata/adoption_utils.h"
#include "koladata/attr_error_utils.h"
#include "koladata/casting.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/data_slice_repr.h"
#include "koladata/error_repr_utils.h"
#include "koladata/internal/casting.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/op_utils/agg_common_schema.h"
#include "koladata/internal/op_utils/deep_cast.h"
#include "koladata/internal/op_utils/qexpr.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/schema_utils.h"
#include "koladata/metadata_utils.h"
#include "koladata/object_factories.h"
#include "koladata/operators/utils.h"
#include "koladata/proto/proto_schema_utils.h"
#include "koladata/schema_utils.h"

namespace koladata::ops {
namespace {

class NewSchemaOperator : public arolla::QExprOperator {
 public:
  explicit NewSchemaOperator(absl::Span<const arolla::QTypePtr> input_types)
      : QExprOperator(input_types, arolla::GetQType<DataSlice>()) {}

  absl::StatusOr<std::unique_ptr<arolla::BoundOperator>> DoBind(
      absl::Span<const arolla::TypedSlot> input_slots,
      arolla::TypedSlot output_slot) const final {
    return MakeBoundOperator(
        "kd.schema.new_schema",
        [named_tuple_slot = input_slots[0],
         output_slot = output_slot.UnsafeToSlot<DataSlice>()](
            arolla::EvaluationContext* ctx,
            arolla::FramePtr frame) -> absl::Status {
          auto attr_names = GetFieldNames(named_tuple_slot);
          auto values = GetValueDataSlices(named_tuple_slot, frame);
          auto db = koladata::DataBag::EmptyMutable();
          ASSIGN_OR_RETURN(auto result, CreateSchema(db, attr_names, values));
          frame.Set(output_slot, result.UnsafeMakeWholeOnImmutableDb());
          return absl::OkStatus();
        });
  }
};

class UuSchemaOperator : public arolla::QExprOperator {
 public:
  explicit UuSchemaOperator(absl::Span<const arolla::QTypePtr> input_types)
      : QExprOperator(input_types, arolla::GetQType<DataSlice>()) {}

  absl::StatusOr<std::unique_ptr<arolla::BoundOperator>> DoBind(
      absl::Span<const arolla::TypedSlot> input_slots,
      arolla::TypedSlot output_slot) const final {
    return MakeBoundOperator(
        "kd.schema.uu_schema",
        [seed_slot = input_slots[0].UnsafeToSlot<DataSlice>(),
         named_tuple_slot = input_slots[1],
         output_slot = output_slot.UnsafeToSlot<DataSlice>()](
            arolla::EvaluationContext* ctx,
            arolla::FramePtr frame) -> absl::Status {
          ASSIGN_OR_RETURN(absl::string_view seed,
                           GetStringArgument(frame.Get(seed_slot), "seed"));
          auto attr_names = GetFieldNames(named_tuple_slot);
          auto values = GetValueDataSlices(named_tuple_slot, frame);
          auto db = koladata::DataBag::EmptyMutable();
          ASSIGN_OR_RETURN(auto result,
                           CreateUuSchema(db, seed, attr_names, values));
          frame.Set(output_slot, result.UnsafeMakeWholeOnImmutableDb());
          return absl::OkStatus();
        });
  }
};

class NamedSchemaOperator : public arolla::QExprOperator {
 public:
  explicit NamedSchemaOperator(absl::Span<const arolla::QTypePtr> input_types)
      : QExprOperator(input_types, arolla::GetQType<DataSlice>()) {}

  absl::StatusOr<std::unique_ptr<arolla::BoundOperator>> DoBind(
      absl::Span<const arolla::TypedSlot> input_slots,
      arolla::TypedSlot output_slot) const final {
    return MakeBoundOperator(
        "kd.schema.named_schema",
        [name_slot = input_slots[0].UnsafeToSlot<DataSlice>(),
         named_tuple_slot = input_slots[1],
         output_slot = output_slot.UnsafeToSlot<DataSlice>()](
            arolla::EvaluationContext* ctx,
            arolla::FramePtr frame) -> absl::Status {
          ASSIGN_OR_RETURN(absl::string_view name,
                           GetStringArgument(frame.Get(name_slot), "name"));
          auto attr_names = GetFieldNames(named_tuple_slot);
          auto values = GetValueDataSlices(named_tuple_slot, frame);
          auto db = koladata::DataBag::EmptyMutable();
          ASSIGN_OR_RETURN(auto result,
                           CreateNamedSchema(db, name, attr_names, values));
          frame.Set(output_slot, result.UnsafeMakeWholeOnImmutableDb());
          return absl::OkStatus();
        });
  }
};

// Returns true if `from_schema -> to_schema` is a same-kind numeric narrowing
// (`INT64 -> INT32` or `FLOAT64 -> FLOAT32`).
bool IsNumericNarrowing(const internal::DataItem& from_schema,
                        const internal::DataItem& to_schema) {
  return (from_schema == schema::kInt64 && to_schema == schema::kInt32) ||
         (from_schema == schema::kFloat64 && to_schema == schema::kFloat32);
}

// Returns true if `from_schema` is not statically incompatible with `to_schema`
// for narrow-casting (`OBJECT` is validated dynamically on the data; struct
// schemas are validated recursively by `DeepCastOp`).
bool IsProbablyNarrowCastableTo(const internal::DataItem& from_schema,
                                const internal::DataItem& to_schema,
                                bool allow_numeric_narrowing) {
  DCHECK(from_schema.is_schema());
  DCHECK(to_schema.is_schema());
  if (from_schema == schema::kObject) {
    return true;
  }
  if (from_schema.holds_value<internal::ObjectId>() &&
      (to_schema.holds_value<internal::ObjectId>() ||
       to_schema == schema::kObject)) {
    return true;
  }
  return (allow_numeric_narrowing &&
          IsNumericNarrowing(from_schema, to_schema)) ||
         schema::IsImplicitlyCastableTo(from_schema, to_schema);
}

// Narrowing leaf-cast callback for `InternalDeepCastToNarrow`. For `OBJECT`
// leaves, dynamically validates the underlying data schema (allowing implicit
// promotion or same-kind numeric narrowing when `allow_numeric_narrowing` is
// true; non-empty `OBJECT -> ITEMID`/`NONE` and non-`DType` `OBJECT -> SCHEMA`
// fail naturally via `schema::GetDataSchema`). Non-`OBJECT` leaves are already
// statically checked by `DeepCastOp` before this callback runs.
absl::StatusOr<internal::DataSliceImpl> CastDataToNarrow(
    const internal::DataSliceImpl& values, const internal::DataItem& src_schema,
    const internal::DataItem& target_schema, bool allow_numeric_narrowing) {
  DCHECK(!target_schema.is_struct_schema() && target_schema != schema::kObject);
  DCHECK_GT(values.present_count(), 0);
  if (src_schema == schema::kObject) {
    if (target_schema.is_primitive_schema() &&
        values.dtype() == target_schema.value<schema::DType>().qtype()) {
      return values;
    }
    const internal::DataItem data_schema = schema::GetDataSchema(values);
    if (!data_schema.has_value() ||
        !(schema::IsImplicitlyCastableTo(data_schema, target_schema) ||
          (allow_numeric_narrowing &&
           IsNumericNarrowing(data_schema, target_schema)))) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "unsupported narrowing cast from %v to %v",
          data_schema.has_value() ? data_schema : src_schema, target_schema));
    }
  }
  return schema::CastDataTo(values, target_schema);
}

absl::StatusOr<internal::DeepCastParams> ParseDeepCastParams(
    const DataSlice& allow_removing_attrs, const DataSlice& allow_new_attrs,
    const DataSlice& allow_dict_as_entity) {
  RETURN_IF_ERROR(ExpectPresentScalar("allow_removing_attrs",
                                      allow_removing_attrs, schema::kBool));
  RETURN_IF_ERROR(
      ExpectPresentScalar("allow_new_attrs", allow_new_attrs, schema::kBool));
  RETURN_IF_ERROR(ExpectPresentScalar("allow_dict_as_entity",
                                      allow_dict_as_entity, schema::kBool));
  return internal::DeepCastParams{
      .allow_removing_attrs = allow_removing_attrs.item().value<bool>(),
      .allow_new_attrs = allow_new_attrs.item().value<bool>(),
      .allow_dict_as_entity = allow_dict_as_entity.item().value<bool>(),
  };
}
}  // namespace

absl::StatusOr<arolla::OperatorPtr> NewSchemaOperatorFamily::DoGetOperator(
    absl::Span<const arolla::QTypePtr> input_types,
    arolla::QTypePtr output_type) const {
  if (input_types.size() != 2) {
    return absl::InvalidArgumentError("requires exactly 2 arguments");
  }
  // input_types[-1] is a _hidden_seed_ argument used for non-determinism.
  RETURN_IF_ERROR(VerifyNamedTuple(input_types[0]));
  return arolla::EnsureOutputQTypeMatches(
      std::make_shared<NewSchemaOperator>(input_types), input_types,
      output_type);
}

absl::StatusOr<arolla::OperatorPtr> UuSchemaOperatorFamily::DoGetOperator(
    absl::Span<const arolla::QTypePtr> input_types,
    arolla::QTypePtr output_type) const {
  if (input_types.size() != 2) {
    return absl::InvalidArgumentError("requires exactly 2 arguments");
  }
  if (input_types[0] != arolla::GetQType<DataSlice>()) {
    return absl::InvalidArgumentError(
        "requires first argument to be DataSlice");
  }
  RETURN_IF_ERROR(VerifyNamedTuple(input_types[1]));
  return arolla::EnsureOutputQTypeMatches(
      std::make_shared<UuSchemaOperator>(input_types), input_types,
      output_type);
}

absl::StatusOr<arolla::OperatorPtr> NamedSchemaOperatorFamily::DoGetOperator(
    absl::Span<const arolla::QTypePtr> input_types,
    arolla::QTypePtr output_type) const {
  if (input_types.size() != 2) {
    return absl::InvalidArgumentError("requires exactly 2 arguments");
  }
  if (input_types[0] != arolla::GetQType<DataSlice>()) {
    return absl::InvalidArgumentError(
        "requires first argument to be DataSlice");
  }
  RETURN_IF_ERROR(VerifyNamedTuple(input_types[1]));
  return arolla::EnsureOutputQTypeMatches(
      std::make_shared<NamedSchemaOperator>(input_types), input_types,
      output_type);
}

absl::StatusOr<DataSlice> InternalMaybeNamedSchema(
    const DataSlice& name_or_schema) {
  if (name_or_schema.is_item() &&
      name_or_schema.item().holds_value<arolla::Text>()) {
    ASSIGN_OR_RETURN(absl::string_view name,
                     GetStringArgument(name_or_schema, "name"));
    auto db = koladata::DataBag::EmptyMutable();
    ASSIGN_OR_RETURN(auto res, CreateNamedSchema(db, name, {}, {}));
    return res.UnsafeMakeWholeOnImmutableDb();
  } else {
    RETURN_IF_ERROR(name_or_schema.VerifyIsSchema());
    return name_or_schema;
  }
}

absl::StatusOr<DataSlice> CastTo(const DataSlice& x, const DataSlice& schema) {
  RETURN_IF_ERROR(schema.VerifyIsSchema());
  if (schema.IsStructSchema()) {
    return casting_internal::ToEntity(x, schema);
  }
  if (schema.item() == schema::kObject &&
      x.GetSchemaImpl().is_struct_schema()) {
    // If the slice is empty and has no bag, we don't need to create a bag to
    // embed the schema (which would be ignored anyway on empty slices).
    // We can just return the empty slice with OBJECT schema and no bag.
    if (x.IsEmpty() && x.GetBag() == nullptr) {
      return ::koladata::ToObject(x, /*validate_schema=*/false);
    }
    // This requires embedding the entity schema, which is a mutating operation.
    AdoptionQueue adoption_queue;
    adoption_queue.Add(x);
    DataBagPtr result_db = DataBag::EmptyMutable();
    RETURN_IF_ERROR(adoption_queue.AdoptInto(*result_db));
    ASSIGN_OR_RETURN(auto res,
                     ::koladata::ToObject(x.WithBag(std::move(result_db))));
    DCHECK(res.GetBag() != nullptr);
    return res.UnsafeMakeWholeOnImmutableDb();
  }
  return ::koladata::CastToExplicit(x, schema.item(),
                                    {.validate_schema = true});
}

absl::StatusOr<DataSlice> DeepCastTo(const DataSlice& x,
                                     const DataSlice& schema,
                                     const DataSlice& allow_removing_attrs,
                                     const DataSlice& allow_new_attrs,
                                     const DataSlice& allow_dict_as_entity) {
  RETURN_IF_ERROR(schema.VerifyIsSchema());
  ASSIGN_OR_RETURN(internal::DeepCastParams params,
                   ParseDeepCastParams(allow_removing_attrs, allow_new_attrs,
                                       allow_dict_as_entity));
  if (!schema.IsStructSchema() && schema.item() != schema::kObject) {
    return ::koladata::CastToExplicit(x, schema.item());
  }
  return casting_internal::DeepCast(x, schema, params,
                                    casting_internal::IsProbablyDeepCastableTo);
}

absl::StatusOr<DataSlice> InternalDeepCastToNarrow(
    const DataSlice& x, const DataSlice& schema,
    const DataSlice& allow_removing_attrs, const DataSlice& allow_new_attrs,
    const DataSlice& allow_dict_as_entity,
    const DataSlice& allow_numeric_narrowing) {
  RETURN_IF_ERROR(schema.VerifyIsSchema());
  ASSIGN_OR_RETURN(internal::DeepCastParams params,
                   ParseDeepCastParams(allow_removing_attrs, allow_new_attrs,
                                       allow_dict_as_entity));
  RETURN_IF_ERROR(ExpectPresentScalar("allow_numeric_narrowing",
                                      allow_numeric_narrowing, schema::kBool));
  const bool numeric_narrowing = allow_numeric_narrowing.item().value<bool>();
  if (!schema.IsStructSchema() && schema.item() != schema::kObject) {
    if (numeric_narrowing && (schema.item() == schema::kInt32 ||
                              schema.item() == schema::kFloat32)) {
      const internal::DataItem from_schema =
          x.GetSchemaImpl() == schema::kObject
              ? x.VisitImpl([](const auto& impl) {
                  return schema::GetDataSchema(impl);
                })
              : x.GetSchemaImpl();
      if (IsNumericNarrowing(from_schema, schema.item())) {
        return ::koladata::CastToExplicit(x, schema.item());
      }
    }
    return ::koladata::CastToNarrow(x, schema.item());
  }
  auto schema_compatible_cb = [numeric_narrowing](
                                  const internal::DataItem& from_schema,
                                  const internal::DataItem& to_schema) {
    return IsProbablyNarrowCastableTo(from_schema, to_schema,
                                      numeric_narrowing);
  };
  auto cast_data_cb = [numeric_narrowing](
                          const internal::DataSliceImpl& values,
                          const internal::DataItem& src_schema,
                          const internal::DataItem& target_schema) {
    return CastDataToNarrow(values, src_schema, target_schema,
                            numeric_narrowing);
  };
  return casting_internal::DeepCast(
      x, schema, params, schema_compatible_cb,
      internal::DeepCastOp::CastingCallback(cast_data_cb));
}

absl::StatusOr<DataSlice> InternalCastToImplicit(const DataSlice& x,
                                                 const DataSlice& schema) {
  RETURN_IF_ERROR(schema.VerifyIsSchema());
  ASSIGN_OR_RETURN(auto x_with_bag,
                   casting_internal::WithAdoptedSchema(x, schema));
  return ::koladata::CastToImplicit(x_with_bag, schema.item());
}

absl::StatusOr<DataSlice> InternalCastToNarrow(const DataSlice& x,
                                               const DataSlice& schema) {
  RETURN_IF_ERROR(schema.VerifyIsSchema());
  ASSIGN_OR_RETURN(auto x_with_bag,
                   casting_internal::WithAdoptedSchema(x, schema));
  return ::koladata::CastToNarrow(x_with_bag, schema.item());
}

absl::StatusOr<DataSlice> UnsafeCastTo(const DataSlice& x,
                                       const DataSlice& schema) {
  // This impl mustn't be used for embedding schemas.
  DCHECK(!(schema.item() == schema::kObject &&
           x.GetSchemaImpl().is_struct_schema()));
  if (schema.IsStructSchema()) {
    return x.WithSchema(schema);
  } else {
    return CastTo(x, schema);
  }
}

absl::StatusOr<DataSlice> ListSchema(const DataSlice& item_schema) {
  auto db = koladata::DataBag::EmptyMutable();
  ASSIGN_OR_RETURN(auto list_schema, CreateListSchema(db, item_schema));
  return list_schema.UnsafeMakeWholeOnImmutableDb();
}

absl::StatusOr<DataSlice> DictSchema(const DataSlice& key_schema,
                                     const DataSlice& value_schema) {
  auto db = koladata::DataBag::EmptyMutable();
  ASSIGN_OR_RETURN(auto dict_schema,
                   CreateDictSchema(db, key_schema, value_schema));
  return dict_schema.UnsafeMakeWholeOnImmutableDb();
}

absl::StatusOr<DataSlice> AggCommonSchema(const DataSlice& x) {
  RETURN_IF_ERROR(ExpectSchema("x", x));
  if (x.is_item()) {
    return absl::InvalidArgumentError(
        "aggregation is not supported for scalar DataItems");
  }
  const auto& shape = x.GetShape();
  ASSIGN_OR_RETURN(auto res,
                   internal::AggCommonSchemaOp(x.slice(), shape.edges().back()),
                   KodaErrorCausedByNoCommonSchemaError(_, x.GetBag()));
  return DataSlice::Create(std::move(res), shape.RemoveDims(shape.rank() - 1),
                           internal::DataItem(schema::kSchema), x.GetBag());
}

absl::StatusOr<DataSlice> GetNoFollowedSchema(const DataSlice& schema_ds) {
  return schema_ds.GetNoFollowedSchema();
}

absl::StatusOr<DataSlice> GetSchemaName(const DataSlice& schema) {
  RETURN_IF_ERROR(schema.VerifyIsSchema());
  if (schema.IsNamedSchema()) {
    ASSIGN_OR_RETURN(auto name, schema.GetAttr(schema::kSchemaNameAttr));
    return name.WithBag(nullptr);
  }
  return DataSlice::Create(internal::DataItem(),
                           internal::DataItem(schema::kString));
}

absl::StatusOr<DataSlice> GetSchemaRepr(const DataSlice& schema) {
  RETURN_IF_ERROR(schema.VerifyIsSchema());
  auto lookup_status = ValidateAttrLookupAllowed(schema);
  if (lookup_status.ok()) {
    ASSIGN_OR_RETURN(auto has_name, schema.HasAttr(schema::kSchemaNameAttr));
    if (!has_name.IsEmpty()) {
      ASSIGN_OR_RETURN(auto name, schema.GetAttr(schema::kSchemaNameAttr));
      return name.WithBag(nullptr);
    }
    // Special handling for from_proto schemas.
    auto metadata_or_status = GetMetadataForSchemaSlice(schema);
    if (metadata_or_status.ok()) {
      ASSIGN_OR_RETURN(auto has_proto_name,
                       metadata_or_status->HasAttr(
                           schema::kProtoSchemaMetadataFullNameAttr));
      if (!has_proto_name.IsEmpty()) {
        ASSIGN_OR_RETURN(auto proto_name,
                         metadata_or_status->GetAttr(
                             schema::kProtoSchemaMetadataFullNameAttr));
        return DataSlice::Create(
            internal::DataItem(arolla::Text(absl::StrCat(
                "FromProto[",
                static_cast<absl::string_view>(
                    proto_name.item().value<arolla::Text>()),
                "]"))),
            internal::DataItem(schema::kString));
      }
    }
  }
  ASSIGN_OR_RETURN(auto repr, DataSliceToStr(schema));
  if (schema.item().holds_value<internal::ObjectId>()) {
    repr += absl::StrFormat(
        " with id %s", ObjectIdStr(schema.item().value<internal::ObjectId>()));
  }
  return DataSlice::Create(internal::DataItem(arolla::Text(std::move(repr))),
                           internal::DataItem(schema::kString));
}

}  // namespace koladata::ops
