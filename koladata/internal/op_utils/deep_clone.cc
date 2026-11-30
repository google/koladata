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
#include "koladata/internal/op_utils/deep_clone.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/edge.h"
#include "arolla/memory/buffer.h"
#include "arolla/qexpr/eval_context.h"
#include "arolla/qexpr/operators/dense_array/edge_ops.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/text.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/op_utils/abstract_visitor.h"
#include "koladata/internal/op_utils/extract.h"
#include "koladata/internal/op_utils/has.h"
#include "koladata/internal/op_utils/presence_and.h"
#include "koladata/internal/op_utils/vectorized_traverser.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/slice_builder.h"
#include "koladata/internal/uuid_object.h"
#include "koladata/internal/uuid_schemas.h"

namespace koladata::internal {

namespace {

absl::StatusOr<DataSliceImpl> MaskByPresence(const DataSliceImpl& objects,
                                             const DataSliceImpl& presence) {
  if (presence.present_count() == objects.size()) {
    return objects;
  }
  ASSIGN_OR_RETURN(DataSliceImpl mask, HasOp()(presence));
  return PresenceAndOp()(objects, mask);
}

// Calls `fn` for each AllocationId present in `ds` (scanning present
// ObjectIds when `allocation_ids()` may contain stale/small entries). May
// invoke `fn` multiple times for interleaved allocations.
template <typename Fn>
void ForEachAllocationId(const DataSliceImpl& ds, Fn fn) {
  const AllocationIdSet& allocs = ds.allocation_ids();
  if (!allocs.contains_small_allocation_id() && allocs.size() == 1 &&
      ds.dtype() == arolla::GetQType<ObjectId>() && ds.present_count() > 0) {
    fn(allocs.ids()[0]);
    return;
  }
  ds.VisitValues([&]<class T>(const arolla::DenseArray<T>& arr) {
    if constexpr (std::is_same_v<T, ObjectId>) {
      std::optional<AllocationId> last_alloc;
      arr.ForEachPresent([&](int64_t /*i*/, ObjectId obj) {
        AllocationId alloc_id(obj);
        if (alloc_id != last_alloc) {
          last_alloc = alloc_id;
          fn(alloc_id);
        }
      });
    }
  });
}

// Visitor used in a secondary VectorizedTraverser to resolve derived list and
// dict schema ObjectIds in topological post-order.
class DerivedIdVisitor : public AbstractVisitor {
 public:
  explicit DerivedIdVisitor(
      absl::flat_hash_map<AllocationId, AllocationId>& allocation_tracker)
      : allocation_tracker_(allocation_tracker) {}

  absl::StatusOr<DataSliceImpl> PrevisitSlice(
      const DataSliceImpl& ds, const DataItem& schema,
      const std::optional<AbstractVisitor::TransitionKey>& transition_key,
      const DataItem& parent_token) override {
    if (schema != schema::kSchema) {
      return DataSliceImpl::CreateEmptyAndUnknownType(ds.size());
    }
    if (transition_key.has_value() &&
        transition_key->type == TransitionType::kSliceItem) {
      return SameTokenForAllObjects(ds);
    }
    if (transition_key.has_value() &&
        transition_key->type == TransitionType::kSchemaAttributeName) {
      DCHECK(transition_key->value.holds_value<arolla::Text>());
      absl::string_view attr_name =
          transition_key->value.value<arolla::Text>().view();
      if (schema::IsContainerSchemaAttr(attr_name)) {
        return SameTokenForAllObjects(ds);
      }
    }
    return DataSliceImpl::CreateEmptyAndUnknownType(ds.size());
  }

  absl::StatusOr<DataItem> GetValue(const DataItem& item,
                                    const DataItem& schema) override {
    if (!item.holds_value<ObjectId>() || schema != schema::kSchema) {
      return item;
    }
    if (item.value<ObjectId>().IsNoFollowSchema()) {
      ASSIGN_OR_RETURN(
          auto original_item_clone,
          GetValue(
              DataItem(GetOriginalFromNoFollow(item.value<ObjectId>())),
              schema));
      return DataItem(
          CreateNoFollowWithMainObject(original_item_clone.value<ObjectId>()));
    }
    auto item_it =
        allocation_tracker_.find(AllocationId(item.value<ObjectId>()));
    if (item_it != allocation_tracker_.end() &&
        item_it->second != AllocationId()) {
      return DataItem(
          item_it->second.ObjectByOffset(item.value<ObjectId>().Offset()));
    }
    return item;
  }

  absl::Status VisitSchema(const DataItem& item, const DataItem& schema,
                           bool is_object_schema,
                           absl::Span<const absl::string_view> attr_names,
                           absl::Span<const DataItem> attr_schemas) override {
    if (!item.holds_value<ObjectId>()) {
      return absl::OkStatus();
    }
    DataItem orig_item =
        item.value<ObjectId>().IsNoFollowSchema()
            ? DataItem(GetOriginalFromNoFollow(item.value<ObjectId>()))
            : item;
    AllocationId old_alloc = AllocationId(orig_item.value<ObjectId>());

    std::optional<DataItem> list_items_schema;
    std::optional<DataItem> dict_keys_schema;
    std::optional<DataItem> dict_values_schema;

    DCHECK_EQ(attr_names.size(), attr_schemas.size());
    for (size_t i = 0; i < attr_names.size(); ++i) {
      absl::string_view attr_name = attr_names[i];
      if (attr_name == schema::kListItemsSchemaAttr) {
        list_items_schema = attr_schemas[i];
      } else if (attr_name == schema::kDictKeysSchemaAttr) {
        dict_keys_schema = attr_schemas[i];
      } else if (attr_name == schema::kDictValuesSchemaAttr) {
        dict_values_schema = attr_schemas[i];
      }
    }

    if (list_items_schema.has_value()) {
      DataItem new_schema_item = CreateListSchemaId(*list_items_schema);
      allocation_tracker_[old_alloc] =
          AllocationId(new_schema_item.value<ObjectId>());
    } else if (dict_keys_schema.has_value() && dict_values_schema.has_value()) {
      DataItem new_schema_item =
          CreateDictSchemaId(*dict_keys_schema, *dict_values_schema);
      allocation_tracker_[old_alloc] =
          AllocationId(new_schema_item.value<ObjectId>());
    }
    return absl::OkStatus();
  }

  absl::Status VisitList(const DataItem&, const DataItem&, bool,
                         const DataSliceImpl&) override {
    return absl::OkStatus();
  }

  absl::Status VisitDict(const DataItem&, const DataItem&, bool,
                         const DataSliceImpl&, const DataSliceImpl&) override {
    return absl::OkStatus();
  }

  absl::Status VisitObject(const DataItem&, const DataItem&, bool,
                           absl::Span<const absl::string_view>,
                           absl::Span<const DataItem>) override {
    return absl::OkStatus();
  }

 private:
  absl::flat_hash_map<AllocationId, AllocationId>& allocation_tracker_;
};

// Returns the token of a traversed schema: the first object of its allocation.
//
// The token of a schema is used as `from_item` when its attributes are
// previsited, in order to record the schemas with derived ids (list and dict
// schemas) and the allocations of schemas with metadata. Using the first object
// of the allocation (rather than `schema` itself) ensures that schemas from the
// same big allocation (such as implicit schemas) share a single token and are
// not split into 1-element slices by `PrevisitByToken`. List and dict schemas
// are UUIDs that are alone in their allocations, so they are their own tokens.
DataItem SchemaToken(ObjectId schema) {
  return DataItem(AllocationId(schema).ObjectByOffset(0));
}

class DeepCloneVisitor : public AbstractVisitor {
 public:
  explicit DeepCloneVisitor(DataBagImplPtr new_databag, bool is_schema_slice,
                            const DataBagImpl& databag,
                            DataBagImpl::FallbackSpan fallbacks)
      : new_databag_(std::move(new_databag)),
        is_schema_slice_(is_schema_slice) {
    if (is_schema_slice_) {
      derived_id_traverser_.emplace(
          databag, fallbacks,
          std::make_shared<DerivedIdVisitor>(allocation_tracker_));
    }
  }

  // The token of the parent is used only if the parent is a schema (to record
  // the schemas with derived ids and the allocations of schemas with metadata).
  // So schemas get the tokens of their allocations (see SchemaToken), and all
  // other traversed items share the same token.
  absl::StatusOr<DataSliceImpl> PrevisitSlice(
      const DataSliceImpl& ds, const DataItem& schema,
      const std::optional<AbstractVisitor::TransitionKey>& transition_key,
      const DataItem& parent_token) override {
    if (schema == schema::kSchema) {
      return PrevisitSchemaSlice(ds, transition_key, parent_token);
    }
    if (schema == schema::kObject && transition_key.has_value() &&
        transition_key->type == TransitionType::kSchemaAttributeName) {
      // The items in `ds` are schema_metadata for `parent_token`.
      if (ds.present_count() > 0) {
        DCHECK(parent_token.holds_value<ObjectId>());
        allocations_with_metadata_.insert(
            AllocationId(parent_token.value<ObjectId>()));
        ForEachAllocationId(ds, [&](AllocationId alloc_id) {
          allocation_tracker_.emplace(alloc_id, AllocationId());
        });
      }
      return SameTokenForAllObjects(ds);
    }
    if (schema.holds_value<ObjectId>() || schema == schema::kObject) {
      ForEachAllocationId(ds, [&](AllocationId alloc_id) {
        if (auto [it, inserted] =
                allocation_tracker_.emplace(alloc_id, AllocationId());
            inserted) {
          it->second = NewAllocationIdLike(alloc_id);
        }
      });
      return SameTokenForAllObjects(ds);
    }
    if (schema.holds_value<schema::DType>()) {
      return SameTokenForAllObjects(ds);
    }
    return absl::InternalError("unsupported schema type");
  }

  absl::StatusOr<DataSliceImpl> PrevisitObjectSchemas(
      const DataSliceImpl& objects, const DataSliceImpl& schemas,
      const DataItem& token) override {
    DCHECK_GT(objects.size(), 0);
    DCHECK_EQ(schemas.dtype(), arolla::GetQType<ObjectId>());
    DCHECK_EQ(schemas.present_count(), objects.size());
    const AllocationIdSet& s_allocs = schemas.allocation_ids();
    if (!s_allocs.contains_small_allocation_id() && s_allocs.size() == 1) {
      // All schemas share one AllocationId, so PrevisitItemWithImplicitSchema
      // only needs to run once (subsequent items would all hit `!inserted`).
      if (schemas[0].is_implicit_schema()) {
        RETURN_IF_ERROR(PrevisitItemWithImplicitSchema(objects[0], schemas[0]));
      }
      return AbstractVisitor::PrevisitObjectSchemas(objects, schemas, token);
    }
    for (int64_t i = 0; i < objects.size(); ++i) {
      if (schemas[i].is_implicit_schema()) {
        // The object was already previsited with `schema::kObject`, thus we
        // only need to "clone" the implicit schema.
        RETURN_IF_ERROR(
            PrevisitItemWithImplicitSchema(objects[i], schemas[i]));
      }
    }
    return AbstractVisitor::PrevisitObjectSchemas(objects, schemas, token);
  }

  // Reassigns metadata ids for all allocations that have metadata.
  //
  // The metadata ids are derived from the parent schema ids. Thus if the
  // schemas are cloned, the metadata ids should also be updated.
  //
  // Note, that for explicit schemas, new ids are also derived from the cloned
  // object ids. And we can have a long chains of implicit schemas and metadata
  // objects, where each next object id is derived from the previous one.
  //
  // To handle this, we first find the set of schemas that have metadata, but
  // which ids are not derived from the metadata objects. These schemas are the
  // starting points of the chains of dependent ids.
  //
  // Then we go through all these starting schemas, and for each of them we
  // create a chain of new ids metadata objects and implicit schemas.
  absl::Status AssignMetadataIds() {
    if (allocations_with_metadata_.empty()) {
      return absl::OkStatus();
    }
    std::vector<AllocationId> derived_allocations;
    for (const AllocationId& schema_allocation :
         allocations_with_metadata_) {
      ASSIGN_OR_RETURN(DataItem metadata,
                       CreateUuidWithMainObject(
                           DataItem(schema_allocation.ObjectByOffset(0)),
                           schema::kMetadataSeed));
      ASSIGN_OR_RETURN(
          DataItem next_schema,
          CreateUuidWithMainObject<internal::ObjectId::kUuidImplicitSchemaFlag>(
              metadata, schema::kImplicitSchemaSeed));
      auto next_allocation = AllocationId(next_schema.value<ObjectId>());
      if (allocations_with_metadata_.contains(next_allocation)) {
        derived_allocations.push_back(next_allocation);
      }
    }
    // Remove allocations that are derived from the others.
    for (const AllocationId& schema_allocation : derived_allocations) {
      allocations_with_metadata_.erase(schema_allocation);
    }
    for (AllocationId schema_allocation : allocations_with_metadata_) {
      // For each starting schema allocation, we create a chain of alternating
      // metadata and implicit schema allocations.
      ASSIGN_OR_RETURN(
          DataItem cloned_schema_starting_chain,
          GetValueImpl(DataItem(schema_allocation.ObjectByOffset(0)),
                       DataItem(schema::kSchema)));
      AllocationId cloned_schema_allocation =
          AllocationId(cloned_schema_starting_chain.value<ObjectId>());
      while (true) {
        allocation_tracker_[schema_allocation] = cloned_schema_allocation;
        ASSIGN_OR_RETURN(DataItem metadata,
                         CreateUuidWithMainObject(
                             DataItem(schema_allocation.ObjectByOffset(0)),
                             schema::kMetadataSeed));
        ASSIGN_OR_RETURN(
            DataItem cloned_metadata,
            CreateUuidWithMainObject(
                DataItem(cloned_schema_allocation.ObjectByOffset(0)),
                schema::kMetadataSeed));
        allocation_tracker_[AllocationId(metadata.value<ObjectId>())] =
            AllocationId(cloned_metadata.value<ObjectId>());
        ASSIGN_OR_RETURN(DataItem next_schema,
                         CreateUuidWithMainObject<
                             internal::ObjectId::kUuidImplicitSchemaFlag>(
                             metadata, schema::kImplicitSchemaSeed));
        schema_allocation = AllocationId(next_schema.value<ObjectId>());
        auto it = allocation_tracker_.find(schema_allocation);
        if (it == allocation_tracker_.end()) {
          break;
        }
        ASSIGN_OR_RETURN(DataItem next_cloned_schema,
                         CreateUuidWithMainObject<
                             internal::ObjectId::kUuidImplicitSchemaFlag>(
                             cloned_metadata, schema::kImplicitSchemaSeed));
        cloned_schema_allocation =
            AllocationId(next_cloned_schema.value<ObjectId>());
        it->second = cloned_schema_allocation;
      }
    }
    allocations_with_metadata_.clear();
    return absl::OkStatus();
  }

  absl::StatusOr<DataItem> GetValue(const DataItem& item,
                                    const DataItem& schema) override {
    RETURN_IF_ERROR(EnsureDerivedIdsResolved());
    return GetValueImpl(item, schema);
  }

  absl::StatusOr<DataSliceImpl> GetValues(const DataSliceImpl& items,
                                          const DataItem& schema) override {
    RETURN_IF_ERROR(EnsureDerivedIdsResolved());
    if (items.present_count() == 0) {
      return DataSliceImpl::CreateEmptyAndUnknownType(items.size());
    }
    if (schema == schema::kItemId ||
        (items.allocation_ids().empty() &&
         !items.allocation_ids().contains_small_allocation_id())) {
      return items;
    }
    return items.TransformValues(
        items.size(), std::nullopt,
        [&]<class T>(const arolla::DenseArray<T>& arr)
            -> absl::StatusOr<arolla::DenseArray<T>> {
          if constexpr (std::is_same_v<T, ObjectId>) {
            return RemapObjectIdArray(arr);
          } else {
            return arr;
          }
        });
  }

  absl::StatusOr<DataSliceImpl> GetValues(
      const DataSliceImpl& items, const DataSliceImpl& schemas) override {
    if (schemas.dtype() == arolla::GetQType<ObjectId>()) {
      return GetValues(items, DataItem(schema::kObject));
    }
    return AbstractVisitor::GetValues(items, schemas);
  }

  absl::Status VisitLists(const DataSliceImpl& lists, const DataItem& schema,
                          bool is_object_schema, const DataSliceImpl& items,
                          const arolla::DenseArrayEdge& edge) override {
    ASSIGN_OR_RETURN(DataSliceImpl new_lists, GetValues(lists, schema));
    RETURN_IF_ERROR(SetObjectSchemaAttr(new_lists, schema, is_object_schema));
    return new_databag_->ExtendLists(new_lists, items, edge);
  }

  absl::Status VisitDicts(const DataSliceImpl& dicts, const DataItem& schema,
                          bool is_object_schema, const DataSliceImpl& keys,
                          const DataSliceImpl& values,
                          const arolla::DenseArrayEdge& edge) override {
    ASSIGN_OR_RETURN(DataSliceImpl new_dicts, GetValues(dicts, schema));
    RETURN_IF_ERROR(SetObjectSchemaAttr(new_dicts, schema, is_object_schema));
    if (keys.size() == 0) {
      return absl::OkStatus();
    }
    arolla::EvaluationContext ctx;
    ASSIGN_OR_RETURN(
        ObjectIdArray expanded_arr,
        arolla::DenseArrayExpandOp()(&ctx, new_dicts.values<ObjectId>(), edge));
    DataSliceImpl expanded_dicts = DataSliceImpl::CreateObjectsDataSlice(
        std::move(expanded_arr), new_dicts.allocation_ids());
    return new_databag_->SetInDict(expanded_dicts, keys, values);
  }

  absl::Status VisitEntities(
      const DataSliceImpl& entities, const DataItem& schema,
      bool is_object_schema, absl::Span<const absl::string_view> attr_names,
      absl::Span<const DataSliceImpl> attr_values) override {
    DCHECK_EQ(attr_names.size(), attr_values.size());
    ASSIGN_OR_RETURN(DataSliceImpl new_entities, GetValues(entities, schema));
    RETURN_IF_ERROR(
        SetObjectSchemaAttr(new_entities, schema, is_object_schema));
    for (size_t k = 0; k < attr_names.size(); ++k) {
      RETURN_IF_ERROR(
          new_databag_->SetAttr(new_entities, attr_names[k], attr_values[k]));
    }
    return absl::OkStatus();
  }

  absl::Status VisitObjects(const DataSliceImpl& objects,
                            const DataSliceImpl& schemas,
                            absl::Span<const absl::string_view> attr_names,
                            absl::Span<const DataSliceImpl> attr_values,
                            absl::Span<const DataSliceImpl> has_attr) override {
    DCHECK_EQ(objects.size(), schemas.size());
    DCHECK_EQ(attr_names.size(), attr_values.size());
    DCHECK_EQ(attr_names.size(), has_attr.size());
    ASSIGN_OR_RETURN(DataSliceImpl new_objects,
                     GetValues(objects, DataItem(schema::kObject)));
    ASSIGN_OR_RETURN(DataSliceImpl new_schemas,
                     GetValues(schemas, DataItem(schema::kSchema)));
    RETURN_IF_ERROR(
        new_databag_->SetAttr(new_objects, schema::kSchemaAttr, new_schemas));
    for (size_t k = 0; k < attr_names.size(); ++k) {
      ASSIGN_OR_RETURN(DataSliceImpl masked,
                       MaskByPresence(new_objects, has_attr[k]));
      RETURN_IF_ERROR(
          new_databag_->SetAttr(masked, attr_names[k], attr_values[k]));
    }
    return absl::OkStatus();
  }

  absl::Status VisitSchemas(const DataSliceImpl& schemas,
                            absl::Span<const absl::string_view> attr_names,
                            absl::Span<const DataSliceImpl> attr_values,
                            absl::Span<const DataSliceImpl> has_attr) override {
    DCHECK_EQ(attr_names.size(), attr_values.size());
    DCHECK_EQ(attr_names.size(), has_attr.size());
    ASSIGN_OR_RETURN(DataSliceImpl new_schemas,
                     GetValues(schemas, DataItem(schema::kSchema)));
    bool cloned =
        schemas.size() > 0 && schemas.values<ObjectId>().values[0] !=
                                  new_schemas.values<ObjectId>().values[0];
    for (size_t k = 0; k < attr_names.size(); ++k) {
      if (cloned && attr_names[k] == schema::kSchemaNameAttr) {
        continue;
      }
      ASSIGN_OR_RETURN(DataSliceImpl masked,
                       MaskByPresence(new_schemas, has_attr[k]));
      RETURN_IF_ERROR(
          new_databag_->SetSchemaAttr(masked, attr_names[k], attr_values[k]));
    }
    return absl::OkStatus();
  }

  absl::Status VisitList(const DataItem&, const DataItem&, bool,
                         const DataSliceImpl&) override {
    return absl::InternalError("DeepCloneVisitor uses VisitLists");
  }

  absl::Status VisitDict(const DataItem&, const DataItem&, bool,
                         const DataSliceImpl&, const DataSliceImpl&) override {
    return absl::InternalError("DeepCloneVisitor uses VisitDicts");
  }

  absl::Status VisitObject(const DataItem&, const DataItem&, bool,
                           absl::Span<const absl::string_view>,
                           absl::Span<const DataItem>) override {
    return absl::InternalError(
        "DeepCloneVisitor uses VisitEntities/VisitObjects");
  }

  absl::Status VisitSchema(const DataItem&, const DataItem&, bool,
                           absl::Span<const absl::string_view>,
                           absl::Span<const DataItem>) override {
    return absl::InternalError("DeepCloneVisitor uses VisitSchemas");
  }

  absl::Span<const ObjectId> get_explicit_schemas() const {
    return explicit_schemas_;
  }

 private:
  absl::Status EnsureDerivedIdsResolved() {
    if (!resolved_derived_ids_) {
      // On first GetValue/GetValues/Visit* call, we reassign metadata and
      // list/dict schema ids once, after all Previsits are done.
      RETURN_IF_ERROR(ResolveDerivedObjectIds());
      resolved_derived_ids_ = true;
    }
    return absl::OkStatus();
  }

  void RecordExplicitSchema(ObjectId schema_id) {
    if (explicit_schemas_set_.insert(schema_id).second) {
      explicit_schemas_.push_back(schema_id);
    }
  }

  DataItem GetValueFromTrackedAllocation(const DataItem& item) {
    DCHECK(item.holds_value<ObjectId>());
    auto item_it =
        allocation_tracker_.find(AllocationId(item.value<ObjectId>()));
    if (item_it == allocation_tracker_.end()) {
      return DataItem();
    }
    return DataItem(
        item_it->second.ObjectByOffset(item.value<ObjectId>().Offset()));
  }

  absl::StatusOr<ObjectId> MapObjectId(ObjectId obj) {
    if (obj.IsSchema() && !is_schema_slice_ && !obj.IsImplicitSchema()) {
      // Keep explicit schemas as is unless cloning a schema slice.
      return obj;
    }
    if (obj.IsNoFollowSchema()) {
      ASSIGN_OR_RETURN(ObjectId orig_clone,
                       MapObjectId(GetOriginalFromNoFollow(obj)));
      return CreateNoFollowWithMainObject(orig_clone);
    }
    AllocationId old_alloc(obj);
    auto it = allocation_tracker_.find(old_alloc);
    if (it != allocation_tracker_.end()) {
      return it->second.ObjectByOffset(obj.Offset());
    }
    if (obj.IsImplicitSchema()) {
      // No object with implicit schema in `obj`'s AllocationId was cloned.
      // Thus, we cannot determine new AllocationId for the implicit schemas
      // and create an ExplicitSchemaAllocationId instead.
      return CloneAsExplicitSchema(old_alloc).ObjectByOffset(obj.Offset());
    }
    return absl::InvalidArgumentError(
        absl::StrFormat("new allocation for object %v is not found", obj));
  }

  absl::StatusOr<ObjectIdArray> RemapObjectIdArray(
      const ObjectIdArray& old_arr) {
    arolla::Buffer<ObjectId>::Builder bldr(old_arr.size());
    ObjectId* dst = bldr.GetMutableSpan().data();
    std::optional<std::pair<AllocationId, AllocationId>> last;
    absl::Status status = absl::OkStatus();
    old_arr.ForEachPresent([&](int64_t i, ObjectId obj) {
      if (!status.ok()) {
        return;
      }
      AllocationId old_alloc(obj);
      if (!last.has_value() || old_alloc != last->first) {
        auto mapped = MapObjectId(obj);
        if (!mapped.ok()) {
          status = std::move(mapped).status();
          return;
        }
        last = {old_alloc, AllocationId(*mapped)};
      }
      dst[i] = last->second.ObjectByOffset(obj.Offset());
    });
    RETURN_IF_ERROR(std::move(status));
    return ObjectIdArray{std::move(bldr).Build(), old_arr.bitmap,
                         old_arr.bitmap_bit_offset};
  }

  absl::StatusOr<DataItem> GetValueImpl(const DataItem& item,
                                        const DataItem& schema) {
    if (!item.holds_value<ObjectId>() || schema == schema::kItemId) {
      return item;
    }
    ASSIGN_OR_RETURN(ObjectId mapped, MapObjectId(item.value<ObjectId>()));
    return DataItem(mapped);
  }

  absl::Status PrevisitItemWithImplicitSchema(const DataItem& item,
                                              const DataItem& schema) {
    DCHECK(schema.is_implicit_schema());
    auto [alloc_it, inserted] = allocation_tracker_.emplace(
        AllocationId(schema.value<ObjectId>()), AllocationId());
    if (!inserted) {
      return absl::OkStatus();
    }
    // Don't call `GetValueImpl` here, because it may invalidate `alloc_it` by
    // `allocation_tracker_` updates.
    auto new_item = GetValueFromTrackedAllocation(item);
    if (!new_item.has_value()) {
      return absl::InvalidArgumentError(
          absl::StrFormat("new allocation for object %v is not found", item));
    }
    ASSIGN_OR_RETURN(
        auto new_schema,
        CreateUuidWithMainObject<internal::ObjectId::kUuidImplicitSchemaFlag>(
            new_item, schema::kImplicitSchemaSeed));
    alloc_it->second = AllocationId(new_schema.value<ObjectId>());
    return absl::OkStatus();
  }

  // Returns true if the schema should be traversed further.
  bool PrevisitSchema(const DataItem& schema) {
    if (!schema.holds_value<ObjectId>() || schema.is_implicit_schema()) {
      // For implicit schemas we create a "clone" when encounter them in
      // `schema::kSchemaAttr`, or in GetValue after all Previsits are done.
      return true;
    }
    if (is_schema_slice_) {
      // If deep_clone is called on a schema slice, we clone explicit schemas.
      ObjectId schema_id = schema.value<ObjectId>();
      if (schema_id.IsNoFollowSchema()) {
        schema_id = GetOriginalFromNoFollow(schema_id);
      }
      CloneAsExplicitSchema(AllocationId(schema_id));
      return true;
    } else {
      // We stop the traversal on explicit schemas. Instead, we will extract
      // them later.
      RecordExplicitSchema(schema.value<ObjectId>());
      return false;
    }
  }

  // Previsits `schemas` with PrevisitSchema. Returns the tokens of their
  // allocations for the schemas that should be traversed further.
  absl::StatusOr<DataSliceImpl> PrevisitSchemaSlice(
      const DataSliceImpl& schemas,
      const std::optional<AbstractVisitor::TransitionKey>& transition_key,
      const DataItem& parent_token) {
    if (is_schema_slice_ && transition_key.has_value() &&
        transition_key->type == TransitionType::kSchemaAttributeName) {
      DCHECK(transition_key->value.holds_value<arolla::Text>());
      absl::string_view attr_name =
          transition_key->value.value<arolla::Text>().view();
      if (attr_name == schema::kListItemsSchemaAttr ||
          attr_name == schema::kDictKeysSchemaAttr) {
        schemas_with_derived_ids_.push_back(parent_token);
      }
    }
    if (schemas.is_empty_and_unknown() ||
        schemas.dtype() == arolla::GetQType<schema::DType>()) {
      return DataSliceImpl::CreateEmptyAndUnknownType(schemas.size());
    }
    if (schemas.dtype() == arolla::GetQType<ObjectId>() &&
        schemas.present_count() == schemas.size()) {
      const AllocationIdSet& allocs = schemas.allocation_ids();
      if (!allocs.contains_small_allocation_id() && allocs.size() == 1 &&
          schemas[0].is_implicit_schema()) {
        return DataSliceImpl::Create(
            schemas.size(), SchemaToken(schemas[0].value<ObjectId>()));
      }
    }
    SliceBuilder tokens(schemas.size());
    for (int64_t i = 0; i < schemas.size(); ++i) {
      if (!schemas.present(i)) {
        continue;
      }
      DataItem schema = schemas[i];
      if (PrevisitSchema(schema) && schema.holds_value<ObjectId>()) {
        tokens.InsertIfNotSetAndUpdateAllocIds(
            i, SchemaToken(schema.value<ObjectId>()));
      }
    }
    return std::move(tokens).Build();
  }

  AllocationId CloneAsExplicitSchema(AllocationId allocation_id) {
    auto [alloc_it, inserted] =
        allocation_tracker_.emplace(allocation_id, AllocationId());
    if (inserted) {
      alloc_it->second = AllocateExplicitSchemas(allocation_id.Capacity());
    }
    return alloc_it->second;
  }

  absl::Status ResolveListDictSchemaIds() {
    if (schemas_with_derived_ids_.empty()) {
      return absl::OkStatus();
    }
    DCHECK(derived_id_traverser_.has_value());
    auto schemas_slice = DataSliceImpl::Create(
        arolla::CreateFullDenseArray<DataItem>(schemas_with_derived_ids_));
    RETURN_IF_ERROR(derived_id_traverser_->TraverseSlice(
        schemas_slice, DataItem(schema::kSchema)));
    schemas_with_derived_ids_.clear();
    return absl::OkStatus();
  }

  absl::Status ResolveDerivedObjectIds() {
    RETURN_IF_ERROR(ResolveListDictSchemaIds());
    RETURN_IF_ERROR(AssignMetadataIds());
    return absl::OkStatus();
  }

  absl::Status SetObjectSchemaAttr(const DataSliceImpl& new_objects,
                                   const DataItem& schema,
                                   bool is_object_schema) {
    if (!is_object_schema) {
      return absl::OkStatus();
    }
    ASSIGN_OR_RETURN(DataItem new_schema,
                     GetValue(schema, DataItem(schema::kSchema)));
    return new_databag_->SetAttr(
        new_objects, schema::kSchemaAttr,
        DataSliceImpl::Create(new_objects.size(), std::move(new_schema)));
  }

  DataBagImplPtr new_databag_;
  bool is_schema_slice_;
  absl::flat_hash_map<AllocationId, AllocationId> allocation_tracker_;
  std::optional<VectorizedTraverser> derived_id_traverser_;
  absl::flat_hash_set<AllocationId> allocations_with_metadata_;
  absl::flat_hash_set<ObjectId> explicit_schemas_set_;
  std::vector<ObjectId> explicit_schemas_;
  std::vector<DataItem> schemas_with_derived_ids_;
  bool resolved_derived_ids_ = false;
};

}  // namespace

absl::StatusOr<DataSliceImpl> DeepCloneOp::operator()(
    const DataSliceImpl& ds, const DataItem& schema, const DataBagImpl& databag,
    DataBagImpl::FallbackSpan fallbacks) const {
  auto visitor = std::make_shared<DeepCloneVisitor>(
      DataBagImplPtr::NewRef(new_databag_),
      /*is_schema_slice=*/schema == schema::kSchema, databag, fallbacks);
  auto traverse_op = VectorizedTraverser(databag, fallbacks, visitor);
  RETURN_IF_ERROR(traverse_op.TraverseSlice(ds, schema));
  ASSIGN_OR_RETURN(DataSliceImpl result_slice,
                   visitor->DeepCloneVisitor::GetValues(ds, schema));
  absl::Span<const ObjectId> explicit_schemas = visitor->get_explicit_schemas();
  if (!explicit_schemas.empty()) {
    auto explicit_schemas_slice = DataSliceImpl::Create(
        arolla::CreateFullDenseArray<ObjectId>(explicit_schemas.begin(),
                                               explicit_schemas.end()));
    auto extract_op = ExtractOp(new_databag_);
    // We need to extract all the content that is reachable from the explicit
    // schemas. Some of these items might be already cloned (if reached through
    // different paths), in which case they would have two versions in the new
    // databag (extracted and cloned).
    //
    // DeepCloneVisitor doesn't set attributes for ObjectIds from the initial
    // databag. Thus, we can extract any part of the initial databag, and
    // existing content of the `new_databag_` would not interfere with the
    // extraction.
    RETURN_IF_ERROR(extract_op(explicit_schemas_slice,
                               DataItem(schema::kSchema), databag, fallbacks,
                               nullptr, {}));
  }
  return result_slice;
}

absl::StatusOr<DataItem> DeepCloneOp::operator()(
    const DataItem& item, const DataItem& schema, const DataBagImpl& databag,
    DataBagImpl::FallbackSpan fallbacks) const {
  ASSIGN_OR_RETURN(auto result_slice,
                   (*this)(DataSliceImpl::Create(/*size=*/1, item), schema,
                           databag, fallbacks));
  DCHECK_EQ(result_slice.size(), 1);
  return result_slice[0];
}

}  // namespace koladata::internal
