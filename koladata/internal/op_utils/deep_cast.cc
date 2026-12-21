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
#include "koladata/internal/op_utils/deep_cast.h"

#include <cstdint>
#include <deque>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "absl/algorithm/container.h"
#include "absl/base/no_destructor.h"
#include "absl/base/nullability.h"
#include "absl/base/optimization.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/qexpr/eval_context.h"
#include "arolla/qexpr/operators/dense_array/array_ops.h"
#include "arolla/qexpr/operators/dense_array/logic_ops.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/cancellation.h"
#include "arolla/util/traceme.h"
#include "koladata/internal/casting.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/op_utils/deep_cast_helper.h"
#include "koladata/internal/op_utils/extract.h"
#include "koladata/internal/op_utils/has.h"
#include "koladata/internal/op_utils/in_degree_tracker.h"
#include "koladata/internal/op_utils/presence_and.h"
#include "koladata/internal/op_utils/schema_tracker.h"
#include "koladata/internal/op_utils/vectorized_traverser_utils.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/uuid_object.h"

namespace koladata::internal {
namespace {

using ::koladata::internal::deep_cast_internal::DeepCastHelper;
using ::koladata::internal::vectorized_traverser_internal::
    ValidatePrimitiveTypes;

constexpr absl::string_view kVisitedAttrName = "v";
constexpr absl::string_view kDictAsEntityVisitedAttrName = "d";
constexpr absl::string_view kDictAsEntitySeed = "__dict_as_entity__";

bool IsNoFollowSchema(const DataItem& schema) {
  return schema.is_struct_schema() &&
         schema.value<ObjectId>().IsNoFollowSchema();
}

absl::Status RejectSchemaObjects(const DataSliceImpl& objects,
                                 const DataItem& target_schema) {
  DCHECK_GT(objects.present_count(), 0);
  DCHECK_EQ(objects.dtype(), arolla::GetQType<ObjectId>());
  const AllocationIdSet& allocs = objects.allocation_ids();
  if (!allocs.contains_small_allocation_id() &&
      absl::c_none_of(allocs,
                      [](AllocationId id) { return id.IsSchemasAlloc(); })) {
    return absl::OkStatus();
  }
  absl::Status status = absl::OkStatus();
  objects.values<ObjectId>().ForEachPresent([&](int64_t /*idx*/, ObjectId id) {
    if (status.ok() && id.IsSchema()) {
      if (target_schema == schema::kObject) {
        status = absl::InvalidArgumentError(absl::StrFormat(
            "cannot convert schema value %v to OBJECT; only DType schemas can "
            "be converted to OBJECT",
            id));
      } else {
        status = absl::InvalidArgumentError(absl::StrFormat(
            "cannot cast schema value %v to %v", id, target_schema));
      }
    }
  });
  return status;
}

template <typename SchemasT>
absl::Status ExtractAndMergeSchemas(const SchemasT& schemas,
                                    const DataBagImpl& src_db,
                                    DataBagImpl::FallbackSpan src_fb,
                                    DataBagImpl& dst_db) {
  constexpr MergeOptions kStrictMerge{
      .data_conflict_policy = MergeOptions::kRaiseOnConflict,
      .schema_conflict_policy = MergeOptions::kRaiseOnConflict};
  // Extract via a temporary DataBag and strictly merge so metadata objects
  // reachable from extracted schemas cannot silently overwrite cast data or
  // duplicate list items.
  DataBagImplPtr tmp_db = DataBagImpl::CreateEmptyDatabag();
  ExtractOp extract_op(tmp_db.get());
  RETURN_IF_ERROR(extract_op(schemas, DataItem(schema::kSchema), src_db, src_fb,
                             /*schema_databag=*/nullptr,
                             /*schema_fallbacks=*/{}));
  return dst_db.MergeInplace(*tmp_db, kStrictMerge);
}

// Single-pass, native two-schema BFS deep-casting engine driven by
// `DeepCastHelper`.
class DeepCastProcessor {
 public:
  DeepCastProcessor(DataBagImpl& new_databag, const DataBagImpl& src_db,
                    DataBagImpl::FallbackSpan src_fb,
                    const DataBagImpl& target_schema_db,
                    DataBagImpl::FallbackSpan target_schema_fb,
                    DeepCastParams params,
                    DeepCastOp::AreSchemasCompatible are_schemas_compatible,
                    std::optional<DeepCastOp::CastingCallback> cast_data_cb)
      : new_databag_(new_databag),
        src_db_(src_db),
        src_fb_(src_fb),
        target_schema_db_(target_schema_db),
        target_schema_fb_(target_schema_fb),
        are_schemas_compatible_(are_schemas_compatible),
        cast_data_cb_(cast_data_cb),
        helper_(src_db_, src_fb_, target_schema_db_, target_schema_fb_, params),
        visited_tracker_(DataBagImpl::CreateEmptyDatabag()) {}

  DeepCastProcessor(const DeepCastProcessor&) = delete;
  DeepCastProcessor& operator=(const DeepCastProcessor&) = delete;

  absl::StatusOr<DataSliceImpl> Run(const DataSliceImpl& root_ds,
                                    const DataItem& root_src_schema,
                                    const DataItem& root_target_schema) {
    ASSIGN_OR_RETURN(
        DataSliceImpl cast_root,
        CastAndEnqueue(root_ds, root_src_schema, root_target_schema));
    RETURN_IF_ERROR(ProcessQueue());
    RETURN_IF_ERROR(ExtractTargetAndPassthroughSchemas(root_target_schema));
    return cast_root;
  }

 private:
  struct QueuedSlice {
    DataSliceImpl src_slice;  // dense unique ObjectIds (or empty)
    DataItem src_schema;      // non-NoFollow struct ObjectId or schema::kObject
    DataSliceImpl src_object_schemas;  // set when src_schema == kObject
    DataItem target_schema;  // non-NoFollow struct ObjectId or schema::kObject
    bool is_dict_as_entity = false;
  };

  struct SliceWriteState {
    QueuedSlice queued_slice;
    bool embedded_container_schema = false;
    DataSliceImpl entity_implicit_schemas;
    DataSliceImpl dict_target_objs;
  };

  DataSliceImpl CompactObjectIds(const DataSliceImpl& objects) {
    DCHECK_EQ(objects.dtype(), arolla::GetQType<ObjectId>());
    // Fast path avoiding DenseArrayPresentValuesOp when already dense.
    if (objects.present_count() == objects.size()) {
      return objects;
    }
    return DataSliceImpl::CreateWithPrunedAllocIds(
        objects.allocation_ids(), arolla::DenseArrayPresentValuesOp()(
                                      &eval_ctx_, objects.values<ObjectId>()));
  }

  // Records struct schema ObjectIds found in cast SCHEMA-typed values so their
  // schema definitions are extracted from `src_db_` into `new_databag_`.
  void RecordPassthroughSchemas(const DataSliceImpl& ds) {
    if (ds.present_count() == 0) {
      return;
    }
    ds.VisitValues([&](const auto& array) {
      using T = typename std::decay_t<decltype(array)>::base_type;
      if constexpr (std::is_same_v<T, ObjectId>) {
        array.ForEachPresent([&](int64_t /*idx*/, ObjectId id) {
          if (id.IsSchema()) {
            passthrough_schemas_.push_back(id);
          }
        });
      }
    });
  }

  absl::Status CheckSchemasCompatible(const DataItem& src_schema,
                                      const DataItem& target_schema) const {
    DCHECK(src_schema.is_schema());
    DCHECK(target_schema.is_schema());
    if (IsNoFollowSchema(src_schema)) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "NoFollow schema %v is not supported in deep casting", src_schema));
    }
    if (IsNoFollowSchema(target_schema)) {
      return absl::InvalidArgumentError(
          absl::StrFormat("NoFollow schema %v is not supported in deep casting",
                          target_schema));
    }
    // Struct targets only accept struct, OBJECT, or NONE (for empty/missing)
    // sources, regardless of `are_schemas_compatible_` (e.g. ITEMID -> struct
    // is invalid).
    if (target_schema.is_struct_schema() && !src_schema.is_struct_schema() &&
        src_schema != schema::kObject && src_schema != schema::kNone) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "cannot cast schema %v to %v", src_schema, target_schema));
    }
    if (target_schema == schema::kObject && src_schema == schema::kItemId) {
      return absl::InvalidArgumentError(
          "cannot cast schema ITEMID to OBJECT; ITEMID values do not have a "
          "schema");
    }
    if (!are_schemas_compatible_(src_schema, target_schema)) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "cannot cast schema %v to %v", src_schema, target_schema));
    }
    return absl::OkStatus();
  }

  // Enqueues an empty `QueuedSlice` once per `(src_schema, target_schema)` pair
  // for schema-only (no-data) validation of nested attributes/items/entries
  // when a slice is empty or all-missing. Skipped for `schema::kObject` targets
  // because OBJECT has no target schema graph and schemas are embedded only on
  // present object instances.
  absl::Status EnqueueSchemaPairIfUnseen(const DataItem& src_schema,
                                         const DataItem& target_schema) {
    if (src_schema.is_struct_schema() && target_schema.is_struct_schema() &&
        checked_schema_pairs_
            .emplace(src_schema.value<ObjectId>(),
                     target_schema.value<ObjectId>())
            .second) {
      queue_.push_back(QueuedSlice{.src_schema = src_schema,
                                   .target_schema = target_schema});
    }
    return absl::OkStatus();
  }

  // Validates schema compatibility and enqueues schema-only validation for an
  // empty/unset transition without concrete objects to traverse.
  absl::Status CheckAndEnqueueSchemaPair(const DataItem& src_schema,
                                         const DataItem& target_schema) {
    RETURN_IF_ERROR(CheckSchemasCompatible(src_schema, target_schema));
    return EnqueueSchemaPairIfUnseen(src_schema, target_schema);
  }

  absl::StatusOr<DataSliceImpl> CastToObject(const DataSliceImpl& values,
                                             const DataItem& src_schema) {
    DCHECK_GT(values.present_count(), 0);
    DCHECK_NE(src_schema, schema::kItemId);
    if (src_schema.is_primitive_schema()) {
      RETURN_IF_ERROR(ValidatePrimitiveTypes(values, src_schema));
      return values;
    }
    if (src_schema == schema::kSchema) {
      if (values.dtype() != arolla::GetQType<schema::DType>()) {
        return absl::InvalidArgumentError(absl::StrFormat(
            "cannot convert schema values %v to OBJECT; only DType schemas can "
            "be converted to OBJECT",
            values));
      }
      return values;
    }
    if (src_schema.is_struct_schema()) {
      if (values.dtype() != arolla::GetQType<ObjectId>()) {
        return absl::InvalidArgumentError(
            absl::StrFormat("cannot convert values %v with schema %v to OBJECT",
                            values, src_schema));
      }
      RETURN_IF_ERROR(RejectSchemaObjects(values, DataItem(schema::kObject)));
      RETURN_IF_ERROR(EnqueueEntities(CompactObjectIds(values), src_schema,
                                      DataItem(schema::kObject)));
      return values;
    }
    DCHECK_EQ(src_schema, schema::kObject);
    DataSliceImpl src_objs = InDegreeTracker::FilterToObjects(values);
    if (src_objs.present_count() > 0) {
      RETURN_IF_ERROR(RejectSchemaObjects(src_objs, DataItem(schema::kObject)));
      RETURN_IF_ERROR(EnqueueAndRemapObjects(src_objs, src_schema,
                                             DataItem(schema::kObject))
                          .status());
    }
    return values;
  }

  absl::StatusOr<DataSliceImpl> CastLeafValues(const DataSliceImpl& values,
                                               const DataItem& src_schema,
                                               const DataItem& target_schema) {
    DCHECK(!target_schema.is_struct_schema());
    DCHECK_NE(target_schema, schema::kObject);
    DCHECK_GT(values.present_count(), 0);
    if (src_schema.is_primitive_schema()) {
      RETURN_IF_ERROR(ValidatePrimitiveTypes(values, src_schema));
    }
    ASSIGN_OR_RETURN(DataSliceImpl casted,
                     cast_data_cb_.has_value()
                         ? (*cast_data_cb_)(values, src_schema, target_schema)
                         : schema::CastDataTo(values, target_schema));
    if (casted.size() != values.size()) {
      return absl::InternalError(absl::StrFormat(
          "casting callback returned slice of size %d, expected %d",
          casted.size(), values.size()));
    }
    if (target_schema == schema::kSchema) {
      RecordPassthroughSchemas(casted);
    }
    return casted;
  }

  // Validates schema compatibility, casts/remaps `values`, and enqueues struct
  // or `OBJECT` values for BFS traversal:
  // - For `OBJECT` `target_schema`: validates values and enqueues any present
  //   `ObjectId`s via `CastToObject`, returning `values` unchanged.
  // - For struct `target_schema`: validates `ObjectId`s, enqueues objects (or
  //   schema-only validation if empty), and remaps dicts-as-entities to UUIDs.
  // - For non-struct, non-`OBJECT` `target_schema` (primitives, `ITEMID`,
  //   `SCHEMA`): validates primitive source data and casts via
  //   `CastLeafValues`.
  absl::StatusOr<DataSliceImpl> CastAndEnqueue(const DataSliceImpl& values,
                                               const DataItem& src_schema,
                                               const DataItem& target_schema) {
    RETURN_IF_ERROR(CheckSchemasCompatible(src_schema, target_schema));
    if (values.present_count() == 0) {
      RETURN_IF_ERROR(EnqueueSchemaPairIfUnseen(src_schema, target_schema));
      return DataSliceImpl::CreateEmptyAndUnknownType(values.size());
    }
    // `kNone` is not a primitive schema, so `ValidatePrimitiveTypes` does not
    // cover it.
    if (src_schema == schema::kNone) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "expected missing values for NONE schema, got %v", values));
    }
    if (target_schema == schema::kObject) {
      return CastToObject(values, src_schema);
    }
    if (target_schema.is_struct_schema()) {
      if (values.dtype() != arolla::GetQType<ObjectId>()) {
        return absl::InvalidArgumentError(absl::StrFormat(
            "cannot cast values %v to schema %v", values, target_schema));
      }
      RETURN_IF_ERROR(RejectSchemaObjects(values, target_schema));
      return EnqueueAndRemapObjects(values, src_schema, target_schema);
    }
    return CastLeafValues(values, src_schema, target_schema);
  }

  absl::Status SetAttrSkipMissing(const DataSliceImpl& objects,
                                  absl::string_view attr_name,
                                  const DataSliceImpl& values) {
    DCHECK_GT(objects.present_count(), 0);
    DCHECK_EQ(objects.present_count(), objects.size());
    if (values.present_count() == 0) {
      return absl::OkStatus();
    }
    DataSliceImpl masked_objs = objects;
    if (values.present_count() < objects.size()) {
      ASSIGN_OR_RETURN(DataSliceImpl mask, HasOp()(values));
      ASSIGN_OR_RETURN(masked_objs, PresenceAndOp()(objects, mask));
    }
    return new_databag_.SetAttr(masked_objs, attr_name, values);
  }

  absl::Status EmbedListObjectSchema(const DataSliceImpl& lists) {
    if (!list_of_object_schema_.has_value()) {
      ASSIGN_OR_RETURN(list_of_object_schema_, new_databag_.CreateListSchema(
                                                   DataItem(schema::kObject)));
    }
    return new_databag_.SetAttr(
        lists, schema::kSchemaAttr,
        DataSliceImpl::Create(lists.size(), list_of_object_schema_));
  }

  absl::Status EmbedDictObjectSchema(const DataSliceImpl& dicts) {
    if (!dict_of_object_schema_.has_value()) {
      ASSIGN_OR_RETURN(dict_of_object_schema_, new_databag_.CreateDictSchema(
                                                   DataItem(schema::kObject),
                                                   DataItem(schema::kObject)));
    }
    return new_databag_.SetAttr(
        dicts, schema::kSchemaAttr,
        DataSliceImpl::Create(dicts.size(), dict_of_object_schema_));
  }

  template <typename SrcSchemasT>
  absl::StatusOr<DataSliceImpl> DeduplicateAndTrack(
      const DataSliceImpl& src_objs, const SrcSchemasT& src_schemas,
      const DataItem& target_schema,
      absl::string_view visited_attr = kVisitedAttrName) {
    RETURN_IF_ERROR(
        src_schema_tracker_.SetSchemaCheckNoConflicts(src_objs, src_schemas));
    if (absl::Status status = target_schema_tracker_.SetSchemaCheckNoConflicts(
            src_objs, target_schema);
        !status.ok()) {
      return absl::InvalidArgumentError(
          absl::StrCat("same object cannot be cast to multiple different "
                       "target schemas: ",
                       status.message()));
    }
    return visited_tracker_->InternalSetUnitAttrAndReturnMissingObjects(
        src_objs, visited_attr);
  }

  absl::Status EnqueueEntities(const DataSliceImpl& src_objs,
                               const DataItem& src_schema,
                               const DataItem& target_schema,
                               bool is_dict_as_entity = false) {
    DCHECK(src_schema.is_struct_schema());
    DCHECK(!src_schema.value<ObjectId>().IsNoFollowSchema());
    DCHECK(target_schema.is_struct_schema() ||
           target_schema == schema::kObject);
    DCHECK_GT(src_objs.present_count(), 0);
    ASSIGN_OR_RETURN(
        DataSliceImpl new_src,
        DeduplicateAndTrack(src_objs, src_schema, target_schema,
                            is_dict_as_entity ? kDictAsEntityVisitedAttrName
                                              : kVisitedAttrName));
    if (new_src.present_count() == 0) {
      // Every object in `src_objs` was already enqueued and validated under
      // `(src_schema, target_schema)`.
      return absl::OkStatus();
    }
    // Mark this schema pair as validated for future empty slices; we still
    // enqueue `new_src` because it contains unvisited objects whose data must
    // be cast.
    if (target_schema.is_struct_schema()) {
      checked_schema_pairs_.emplace(src_schema.value<ObjectId>(),
                                    target_schema.value<ObjectId>());
    }
    queue_.push_back(QueuedSlice{.src_slice = std::move(new_src),
                                 .src_schema = src_schema,
                                 .target_schema = target_schema,
                                 .is_dict_as_entity = is_dict_as_entity});
    return absl::OkStatus();
  }

  absl::Status EnqueueBigAllocObjects(const DataSliceImpl& group_objs,
                                      DataSliceImpl group_schemas,
                                      const DataItem& target_schema) {
    absl::Status status = absl::OkStatus();
    group_schemas.values<ObjectId>().ForEachPresent(
        [&](int64_t /*idx*/, ObjectId src_schema_id) {
          if (status.ok()) {
            status =
                CheckSchemasCompatible(DataItem(src_schema_id), target_schema);
          }
        });
    RETURN_IF_ERROR(std::move(status));
    ASSIGN_OR_RETURN(
        DataSliceImpl new_objs,
        DeduplicateAndTrack(group_objs, group_schemas, target_schema));
    if (new_objs.present_count() == 0) {
      return absl::OkStatus();
    }
    // When all objects are newly visited,
    // `InternalSetUnitAttrAndReturnMissingObjects` returns `group_objs` in its
    // original order, so `group_schemas` remains aligned without a `GetSchemas`
    // lookup.
    DataSliceImpl new_schemas = std::move(group_schemas);
    if (new_objs.size() != group_objs.size()) {
      ASSIGN_OR_RETURN(new_schemas, src_schema_tracker_.GetSchemas(new_objs));
    }
    queue_.push_back(QueuedSlice{.src_slice = std::move(new_objs),
                                 .src_schema = DataItem(schema::kObject),
                                 .src_object_schemas = std::move(new_schemas),
                                 .target_schema = target_schema});
    return absl::OkStatus();
  }

  absl::StatusOr<DataSliceImpl> EnqueueAndRemapObjects(
      const DataSliceImpl& values, const DataItem& src_schema,
      const DataItem& target_schema) {
    DataSliceImpl dense_src = CompactObjectIds(values);
    bool any_dict_as_entity = false;
    bool all_dict_as_entity = true;
    auto enqueue_uniform = [&](const DataSliceImpl& objs,
                               const DataItem& schema) -> absl::Status {
      ASSIGN_OR_RETURN(bool is_dict_as_entity,
                       helper_.IsDictAsEntity(schema, target_schema));
      if (is_dict_as_entity) {
        any_dict_as_entity = true;
      } else {
        all_dict_as_entity = false;
      }
      return EnqueueEntities(objs, schema, target_schema, is_dict_as_entity);
    };
    if (src_schema.is_struct_schema()) {
      RETURN_IF_ERROR(enqueue_uniform(dense_src, src_schema));
    } else {
      DCHECK_EQ(src_schema, schema::kObject);
      RETURN_IF_ERROR(helper_.ForEachObjectGroup(
          std::move(dense_src),
          [&](DeepCastHelper::ObjectGroup group) -> absl::Status {
            RETURN_IF_ERROR(arolla::CheckCancellation());
            switch (group.kind) {
              case DeepCastHelper::ObjectGroup::Kind::kUniform:
                RETURN_IF_ERROR(
                    CheckSchemasCompatible(group.schema, target_schema));
                return enqueue_uniform(group.objects, group.schema);
              case DeepCastHelper::ObjectGroup::Kind::kBigAlloc:
                all_dict_as_entity = false;
                return EnqueueBigAllocObjects(
                    group.objects, std::move(group.schemas), target_schema);
            }
            ABSL_UNREACHABLE();
          }));
    }
    if (!any_dict_as_entity) {
      return values;
    }
    DataSliceImpl to_remap = values;
    if (!all_dict_as_entity) {
      ASSIGN_OR_RETURN(
          DataSliceImpl dict_mask,
          visited_tracker_->GetAttr(values, kDictAsEntityVisitedAttrName));
      ASSIGN_OR_RETURN(to_remap, PresenceAndOp()(values, dict_mask));
    }
    ASSIGN_OR_RETURN(DataSliceImpl entities,
                     CreateUuidWithMainObject(to_remap, kDictAsEntitySeed));
    if (all_dict_as_entity) {
      return entities;
    }
    // Use `DataSliceImpl::Create` to prune replaced dict allocation IDs so the
    // returned slice carries only entity allocations.
    ASSIGN_OR_RETURN(ObjectIdArray merged,
                     arolla::DenseArrayPresenceOrOp()(
                         &eval_ctx_, entities.values<ObjectId>(),
                         values.values<ObjectId>()));
    return DataSliceImpl::Create(std::move(merged));
  }

  absl::Status EnsureEntityImplicitSchemas(SliceWriteState& state) {
    if (state.entity_implicit_schemas.is_empty_and_unknown()) {
      ASSIGN_OR_RETURN(
          state.entity_implicit_schemas,
          CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
              state.queued_slice.src_slice, schema::kImplicitSchemaSeed));
    }
    return absl::OkStatus();
  }

  absl::Status HandleChildTransition(
      SliceWriteState& state,
      const DeepCastHelper::ChildTransition& transition) {
    if (const auto* t =
            std::get_if<DeepCastHelper::ListTransition>(&transition)) {
      DCHECK(!state.queued_slice.is_dict_as_entity);
      if (state.queued_slice.target_schema == schema::kObject) {
        DCHECK_GT(state.queued_slice.src_slice.size(), 0);
        RETURN_IF_ERROR(EmbedListObjectSchema(state.queued_slice.src_slice));
        state.embedded_container_schema = true;
      }
      if (!t->edge.has_value()) {
        return CheckAndEnqueueSchemaPair(t->src_item_schema,
                                         t->target_item_schema);
      }
      ASSIGN_OR_RETURN(
          DataSliceImpl casted,
          CastAndEnqueue(t->items, t->src_item_schema, t->target_item_schema));
      return new_databag_.ExtendLists(t->present_lists, casted, *t->edge);
    }
    if (const auto* t =
            std::get_if<DeepCastHelper::DictTransition>(&transition)) {
      DCHECK(!state.queued_slice.is_dict_as_entity);
      if (state.queued_slice.target_schema == schema::kObject) {
        DCHECK_GT(state.queued_slice.src_slice.size(), 0);
        RETURN_IF_ERROR(EmbedDictObjectSchema(state.queued_slice.src_slice));
        state.embedded_container_schema = true;
      }
      if (t->expanded_dicts.size() == 0) {
        RETURN_IF_ERROR(CheckAndEnqueueSchemaPair(t->src_keys_schema,
                                                  t->target_keys_schema));
        return CheckAndEnqueueSchemaPair(t->src_values_schema,
                                         t->target_values_schema);
      }
      ASSIGN_OR_RETURN(
          DataSliceImpl casted_keys,
          CastAndEnqueue(t->keys, t->src_keys_schema, t->target_keys_schema));
      ASSIGN_OR_RETURN(DataSliceImpl casted_values,
                       CastAndEnqueue(t->values, t->src_values_schema,
                                      t->target_values_schema));
      return new_databag_.SetInDict(t->expanded_dicts, casted_keys,
                                    casted_values);
    }
    const auto& t = std::get<DeepCastHelper::EntityAttrTransition>(transition);
    if (t.objects.size() == 0) {
      return CheckAndEnqueueSchemaPair(t.src_attr_schema, t.target_attr_schema);
    }
    if (state.queued_slice.target_schema == schema::kObject) {
      DCHECK(!state.queued_slice.is_dict_as_entity);
      // `src_slice` has dense unique ObjectIds; an equal-size subset matches it
      // in order.
      DataSliceImpl attr_implicit_schemas;
      if (t.objects.size() == state.queued_slice.src_slice.size()) {
        RETURN_IF_ERROR(EnsureEntityImplicitSchemas(state));
        attr_implicit_schemas = state.entity_implicit_schemas;
      } else {
        ASSIGN_OR_RETURN(
            attr_implicit_schemas,
            CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
                t.objects, schema::kImplicitSchemaSeed));
      }
      RETURN_IF_ERROR(new_databag_.SetSchemaAttr(
          attr_implicit_schemas, t.attr_name, DataItem(schema::kObject)));
    }
    ASSIGN_OR_RETURN(
        DataSliceImpl casted,
        CastAndEnqueue(t.values, t.src_attr_schema, t.target_attr_schema));
    if (state.queued_slice.is_dict_as_entity) {
      if (state.dict_target_objs.size() == 0) {
        DCHECK_GT(state.queued_slice.src_slice.size(), 0);
        ASSIGN_OR_RETURN(state.dict_target_objs,
                         CreateUuidWithMainObject(state.queued_slice.src_slice,
                                                  kDictAsEntitySeed));
      }
      DCHECK_EQ(state.dict_target_objs.size(), t.objects.size());
      return SetAttrSkipMissing(state.dict_target_objs, t.attr_name, casted);
    }
    return SetAttrSkipMissing(t.objects, t.attr_name, casted);
  }

  absl::Status ProcessQueue() {
    while (!queue_.empty()) {
      RETURN_IF_ERROR(arolla::CheckCancellation());
      SliceWriteState state{.queued_slice = std::move(queue_.front())};
      queue_.pop_front();
      auto on_transition = [&](const DeepCastHelper::ChildTransition& t) {
        return HandleChildTransition(state, t);
      };
      if (state.queued_slice.src_schema == schema::kObject) {
        DCHECK(!state.queued_slice.is_dict_as_entity);
        RETURN_IF_ERROR(helper_.ForEachChildOfObjects(
            state.queued_slice.src_slice, state.queued_slice.src_object_schemas,
            state.queued_slice.target_schema, on_transition));
      } else {
        RETURN_IF_ERROR(helper_.ForEachChildOfEntities(
            state.queued_slice.src_slice, state.queued_slice.src_schema,
            state.queued_slice.target_schema, on_transition));
      }
      // Embed implicit schemas on entities (including zero-attribute entities)
      // once traversal has validated the entity schema.
      if (state.queued_slice.target_schema == schema::kObject &&
          !state.embedded_container_schema) {
        DCHECK_GT(state.queued_slice.src_slice.size(), 0);
        RETURN_IF_ERROR(EnsureEntityImplicitSchemas(state));
        RETURN_IF_ERROR(new_databag_.SetAttr(state.queued_slice.src_slice,
                                             schema::kSchemaAttr,
                                             state.entity_implicit_schemas));
      }
    }
    return absl::OkStatus();
  }

  absl::Status ExtractTargetAndPassthroughSchemas(
      const DataItem& root_target_schema) {
    if (root_target_schema.is_struct_schema()) {
      RETURN_IF_ERROR(ExtractAndMergeSchemas(root_target_schema,
                                             target_schema_db_,
                                             target_schema_fb_, new_databag_));
    }
    if (!passthrough_schemas_.empty()) {
      DataSliceImpl passthrough_slice =
          DataSliceImpl::Create(arolla::CreateFullDenseArray<ObjectId>(
              std::move(passthrough_schemas_)));
      RETURN_IF_ERROR(ExtractAndMergeSchemas(passthrough_slice, src_db_,
                                             src_fb_, new_databag_));
    }
    return absl::OkStatus();
  }

  DataBagImpl& new_databag_;
  const DataBagImpl& src_db_;
  DataBagImpl::FallbackSpan src_fb_;
  const DataBagImpl& target_schema_db_;
  DataBagImpl::FallbackSpan target_schema_fb_;
  DeepCastOp::AreSchemasCompatible are_schemas_compatible_;
  std::optional<DeepCastOp::CastingCallback> cast_data_cb_;

  arolla::EvaluationContext eval_ctx_;
  DeepCastHelper helper_;
  DataBagImplPtr visited_tracker_;
  SchemaTracker src_schema_tracker_;
  SchemaTracker target_schema_tracker_;

  std::deque<QueuedSlice> queue_;
  absl::flat_hash_set<std::pair<ObjectId, ObjectId>> checked_schema_pairs_;
  DataItem list_of_object_schema_;
  DataItem dict_of_object_schema_;
  std::vector<ObjectId> passthrough_schemas_;
};

}  // namespace

absl::StatusOr<DataSliceImpl> DeepCastOp::operator()(
    const DataSliceImpl& ds, const DataItem& schema, const DataBagImpl& databag,
    DataBagImpl::FallbackSpan fallbacks, const DataItem& target_schema,
    const DataBagImpl* absl_nullable target_schema_databag,
    DataBagImpl::FallbackSpan target_schema_fallbacks) const {
  arolla::profiling::TraceMe traceme("::koladata::internal::DeepCastOp");
  if (!schema.is_schema()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("expected a source schema, got %v", schema));
  }
  if (!target_schema.is_struct_schema() && target_schema != schema::kObject) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "expected a struct or OBJECT target schema, got %v", target_schema));
  }
  if (target_schema.is_implicit_schema()) {
    return absl::InvalidArgumentError(
        "DataSlice cannot have an implicit schema as its schema");
  }
  // Check before `target_schema_databag == nullptr` so bagless NoFollow schemas
  // (e.g. NoFollow(OBJECT)) report the unsupported-NoFollow error.
  if (IsNoFollowSchema(target_schema)) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "NoFollow schema %v is not supported in deep casting", target_schema));
  }
  if (target_schema.is_struct_schema() && target_schema_databag == nullptr) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "target schema %v requires a non-null DataBag", target_schema));
  }
  static const absl::NoDestructor<DataBagImplPtr> kEmptyDb(
      DataBagImpl::CreateEmptyDatabag());
  const DataBagImpl& target_schema_db =
      target_schema_databag != nullptr ? *target_schema_databag : **kEmptyDb;
  DeepCastProcessor processor(*new_databag_, databag, fallbacks,
                              target_schema_db, target_schema_fallbacks,
                              params_, are_schemas_compatible_, cast_data_cb_);
  return processor.Run(ds, schema, target_schema);
}

absl::StatusOr<DataItem> DeepCastOp::operator()(
    const DataItem& item, const DataItem& schema, const DataBagImpl& databag,
    DataBagImpl::FallbackSpan fallbacks, const DataItem& target_schema,
    const DataBagImpl* absl_nullable target_schema_databag,
    DataBagImpl::FallbackSpan target_schema_fallbacks) const {
  ASSIGN_OR_RETURN(DataSliceImpl result_slice,
                   (*this)(DataSliceImpl::Create(/*size=*/1, item), schema,
                           databag, fallbacks, target_schema,
                           target_schema_databag, target_schema_fallbacks));
  DCHECK_EQ(result_slice.size(), 1);
  return result_slice[0];
}

}  // namespace koladata::internal
