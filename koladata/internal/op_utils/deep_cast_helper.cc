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
#include "koladata/internal/op_utils/deep_cast_helper.h"

#include <cstdint>
#include <utility>
#include <variant>
#include <vector>

#include "absl/algorithm/container.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/qexpr/operators/dense_array/edge_ops.h"
#include "arolla/qexpr/operators/dense_array/logic_ops.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/text.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/op_utils/group_by_utils.h"
#include "koladata/internal/op_utils/presence_and.h"
#include "koladata/internal/op_utils/schema_info.h"

namespace koladata::internal::deep_cast_internal {
namespace {

absl::string_view SchemaKindName(const EntitySchemaInfo& info) {
  if (std::holds_alternative<ListSchemaInfo>(info)) {
    return "list";
  }
  return std::holds_alternative<DictSchemaInfo>(info) ? "dict" : "entity";
}

}  // namespace

absl::StatusOr<bool> DeepCastHelper::IsDictAsEntity(
    const DataItem& src_schema, const DataItem& target_schema) const {
  DCHECK(src_schema.is_struct_schema());
  DCHECK(!src_schema.value<ObjectId>().IsNoFollowSchema());
  if (!params_.allow_dict_as_entity || target_schema == schema::kObject) {
    return false;
  }
  DCHECK(target_schema.is_struct_schema());
  DCHECK(!target_schema.value<ObjectId>().IsNoFollowSchema());
  ASSIGN_OR_RETURN(EntitySchemaInfo src_info,
                   GetEntitySchemaInfo(src_schema, src_db_, src_fb_));
  if (!std::holds_alternative<DictSchemaInfo>(src_info)) {
    return false;
  }
  ASSIGN_OR_RETURN(
      EntitySchemaInfo target_info,
      GetEntitySchemaInfo(target_schema, target_schema_db_, target_schema_fb_));
  return std::holds_alternative<ObjectSchemaInfo>(target_info);
}

absl::Status DeepCastHelper::ForEachObjectGroup(DataSliceImpl objects,
                                                ObjectGroupCallback callback) {
  DCHECK_EQ(objects.present_count(), objects.size());
  if (objects.size() == 0) {
    return absl::OkStatus();
  }
  DCHECK_EQ(objects.dtype(), arolla::GetQType<ObjectId>());
  ASSIGN_OR_RETURN(DataSliceImpl obj_schemas,
                   src_db_.GetObjSchemaAttr(objects, src_fb_));
  if (obj_schemas.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "unsupported schema found during traversal among %v in __schema__ "
        "attribute of slice %v",
        obj_schemas, objects));
  }
  DataSliceImpl alloc_keys = ObjectsGroupBy::SchemaAllocationKeys(obj_schemas);
  return group_by_.ByKeys(std::move(alloc_keys))
      .Split(std::move(objects), std::move(obj_schemas))
      .ForEach([&](const DataItem&, DataSliceImpl group_objects,
                   DataSliceImpl group_schemas) -> absl::Status {
        // Both `IsSchema()` and `IsNoFollowSchema()` are allocation-level
        // flags, so checking the first schema covers the entire group.
        ObjectId first_schema = group_schemas.values<ObjectId>().values[0];
        if (!first_schema.IsSchema()) {
          return absl::InvalidArgumentError(absl::StrFormat(
              "unsupported schema found during traversal among %v in "
              "__schema__ attribute of slice %v",
              group_schemas, group_objects));
        }
        if (first_schema.IsNoFollowSchema()) {
          return absl::InvalidArgumentError(absl::StrFormat(
              "NoFollow schema %v is not supported in deep casting",
              group_schemas[0]));
        }
        if (auto single = ObjectsGroupBy::GetItemIfAllEqual(group_schemas);
            single.has_value()) {
          return callback(ObjectGroup{.kind = ObjectGroup::Kind::kUniform,
                                      .objects = std::move(group_objects),
                                      .schema = *std::move(single)});
        }
        ASSIGN_OR_RETURN(std::vector<DataItem> attr_names,
                         GetSchemasAttrNames(group_schemas, src_db_, src_fb_));
        if (absl::c_any_of(attr_names, IsContainerSchemaAttrName)) {
          return group_by_.ByKeys(std::move(group_schemas))
              .Split(std::move(group_objects))
              .ForEach([&](const DataItem& single_schema,
                           DataSliceImpl single_objs) {
                return callback(ObjectGroup{.kind = ObjectGroup::Kind::kUniform,
                                            .objects = std::move(single_objs),
                                            .schema = single_schema});
              });
        }
        return callback(ObjectGroup{.kind = ObjectGroup::Kind::kBigAlloc,
                                    .objects = std::move(group_objects),
                                    .schemas = std::move(group_schemas)});
      });
}

absl::Status DeepCastHelper::ForEachChildOfObjects(
    const DataSliceImpl& objects, const DataSliceImpl& object_schemas,
    const DataItem& target_schema, ChildCallback callback) {
  DCHECK_EQ(objects.size(), object_schemas.size());
  DCHECK_EQ(objects.present_count(), objects.size());
  DCHECK_EQ(object_schemas.present_count(), object_schemas.size());
  DCHECK(target_schema == schema::kObject ||
         (target_schema.is_struct_schema() &&
          !target_schema.value<ObjectId>().IsNoFollowSchema()));
  if (objects.size() == 0) {
    return absl::OkStatus();
  }
  DCHECK_EQ(objects.dtype(), arolla::GetQType<ObjectId>());
  DCHECK_EQ(object_schemas.dtype(), arolla::GetQType<ObjectId>());
  auto emit_attr_groups = [&](absl::string_view attr_name,
                              DataSliceImpl attr_schemas,
                              const DataItem& target_attr_schema) {
    return group_by_.ByKeys(std::move(attr_schemas))
        .Split(objects)
        .ForEach([&](const DataItem& src_attr_schema,
                     DataSliceImpl group_objects) -> absl::Status {
          ASSIGN_OR_RETURN(DataSliceImpl values,
                           src_db_.GetAttr(group_objects, attr_name, src_fb_));
          return callback(
              EntityAttrTransition{.objects = std::move(group_objects),
                                   .attr_name = attr_name,
                                   .values = std::move(values),
                                   .src_attr_schema = src_attr_schema,
                                   .target_attr_schema = target_attr_schema});
        });
  };
  if (target_schema == schema::kObject) {
    ASSIGN_OR_RETURN(std::vector<DataItem> attr_name_items,
                     GetSchemasAttrNames(object_schemas, src_db_, src_fb_));
    for (const DataItem& name_item : attr_name_items) {
      if (IsSchemaAnnotationAttrName(name_item)) {
        continue;
      }
      absl::string_view attr_name = name_item.value<arolla::Text>().view();
      ASSIGN_OR_RETURN(DataSliceImpl attr_schemas,
                       src_db_.GetSchemaAttrAllowMissing(object_schemas,
                                                         attr_name, src_fb_));
      if (attr_schemas.present_count() == 0) {
        continue;
      }
      RETURN_IF_ERROR(emit_attr_groups(attr_name, std::move(attr_schemas),
                                       DataItem(schema::kObject)));
    }
    return absl::OkStatus();
  }

  ASSIGN_OR_RETURN(
      EntitySchemaInfo target_info,
      GetEntitySchemaInfo(target_schema, target_schema_db_, target_schema_fb_));
  const auto* target_entity = std::get_if<ObjectSchemaInfo>(&target_info);
  if (target_entity == nullptr) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "cannot cast entity schemas %v to %s schema %v", object_schemas,
        SchemaKindName(target_info), target_schema));
  }
  absl::flat_hash_set<absl::string_view> target_attr_names;
  target_attr_names.reserve(target_entity->attr_names.size());
  for (const DataItem& name_item : target_entity->attr_names) {
    target_attr_names.insert(name_item.value<arolla::Text>().view());
  }

  ASSIGN_OR_RETURN(std::vector<DataItem> attr_name_items,
                   GetSchemasAttrNames(object_schemas, src_db_, src_fb_));
  struct PendingAttr {
    absl::string_view attr_name;
    DataSliceImpl attr_schemas;
    DataItem target_attr_schema;
  };
  std::vector<PendingAttr> pending_attrs;
  pending_attrs.reserve(attr_name_items.size());
  for (const DataItem& name_item : attr_name_items) {
    if (IsSchemaAnnotationAttrName(name_item)) {
      continue;
    }
    absl::string_view attr_name = name_item.value<arolla::Text>().view();
    ASSIGN_OR_RETURN(
        DataSliceImpl attr_schemas,
        src_db_.GetSchemaAttrAllowMissing(object_schemas, attr_name, src_fb_));
    // `GetSchemasAttrNames` returns a superset across the whole allocation
    // (including removed attrs and attrs only on other schemas in the alloc),
    // so skip absent attrs before matching against `target_attr_names`.
    if (attr_schemas.present_count() == 0) {
      continue;
    }
    if (target_attr_names.erase(attr_name) == 0) {
      if (!params_.allow_removing_attrs) {
        return absl::InvalidArgumentError(absl::StrFormat(
            "cannot cast schemas %v to %v: attribute '%s' is missing in "
            "target schema",
            object_schemas, target_schema, attr_name));
      }
      continue;
    }
    if (!params_.allow_new_attrs &&
        attr_schemas.present_count() < objects.present_count()) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "cannot cast schemas %v to %v: attribute '%s' is missing in some "
          "source schemas",
          object_schemas, target_schema, attr_name));
    }
    ASSIGN_OR_RETURN(DataItem target_attr_schema,
                     target_schema_db_.GetSchemaAttr(target_schema, attr_name,
                                                     target_schema_fb_));
    pending_attrs.push_back(
        PendingAttr{.attr_name = attr_name,
                    .attr_schemas = std::move(attr_schemas),
                    .target_attr_schema = std::move(target_attr_schema)});
  }
  if (!params_.allow_new_attrs && !target_attr_names.empty()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "cannot cast schemas %v to %v: attribute '%s' is missing in source "
        "schemas",
        object_schemas, target_schema,
        *absl::c_min_element(target_attr_names)));
  }
  for (PendingAttr& attr : pending_attrs) {
    RETURN_IF_ERROR(emit_attr_groups(
        attr.attr_name, std::move(attr.attr_schemas), attr.target_attr_schema));
  }
  return absl::OkStatus();
}

absl::Status DeepCastHelper::ForEachChildOfEntities(
    const DataSliceImpl& entities, const DataItem& src_schema,
    const DataItem& target_schema, ChildCallback callback) {
  DCHECK_EQ(entities.present_count(), entities.size());
  DCHECK(entities.size() == 0 ||
         entities.dtype() == arolla::GetQType<ObjectId>());
  DCHECK(src_schema.is_struct_schema());
  DCHECK(!src_schema.value<ObjectId>().IsNoFollowSchema());
  ASSIGN_OR_RETURN(EntitySchemaInfo src_info,
                   GetEntitySchemaInfo(src_schema, src_db_, src_fb_));
  if (target_schema == schema::kObject) {
    if (const auto* src_list = std::get_if<ListSchemaInfo>(&src_info)) {
      return ForEachListItems(entities, src_list->item_schema,
                              DataItem(schema::kObject), callback);
    }
    if (const auto* src_dict = std::get_if<DictSchemaInfo>(&src_info)) {
      return ForEachDictEntries(
          entities, src_dict->keys_schema, src_dict->values_schema,
          DataItem(schema::kObject), DataItem(schema::kObject), callback);
    }
    const auto& src_entity = std::get<ObjectSchemaInfo>(src_info);
    for (const DataItem& name_item : src_entity.attr_names) {
      absl::string_view attr_name = name_item.value<arolla::Text>().view();
      ASSIGN_OR_RETURN(DataItem src_attr_schema,
                       src_db_.GetSchemaAttr(src_schema, attr_name, src_fb_));
      DataSliceImpl values;
      if (entities.size() > 0) {
        ASSIGN_OR_RETURN(values, src_db_.GetAttr(entities, attr_name, src_fb_));
      }
      RETURN_IF_ERROR(callback(EntityAttrTransition{
          .objects = entities,
          .attr_name = attr_name,
          .values = std::move(values),
          .src_attr_schema = std::move(src_attr_schema),
          .target_attr_schema = DataItem(schema::kObject)}));
    }
    return absl::OkStatus();
  }

  DCHECK(target_schema.is_struct_schema());
  DCHECK(!target_schema.value<ObjectId>().IsNoFollowSchema());
  ASSIGN_OR_RETURN(
      EntitySchemaInfo target_info,
      GetEntitySchemaInfo(target_schema, target_schema_db_, target_schema_fb_));

  if (const auto* src_list = std::get_if<ListSchemaInfo>(&src_info)) {
    const auto* target_list = std::get_if<ListSchemaInfo>(&target_info);
    if (target_list == nullptr) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "cannot cast list schema %v to %s schema %v", src_schema,
          SchemaKindName(target_info), target_schema));
    }
    return ForEachListItems(entities, src_list->item_schema,
                            target_list->item_schema, callback);
  }

  if (const auto* src_dict = std::get_if<DictSchemaInfo>(&src_info)) {
    if (const auto* target_dict = std::get_if<DictSchemaInfo>(&target_info)) {
      return ForEachDictEntries(
          entities, src_dict->keys_schema, src_dict->values_schema,
          target_dict->keys_schema, target_dict->values_schema, callback);
    }
    const auto* target_entity = std::get_if<ObjectSchemaInfo>(&target_info);
    if (target_entity == nullptr || !params_.allow_dict_as_entity) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "cannot cast dict schema %v to %s schema %v", src_schema,
          SchemaKindName(target_info), target_schema));
    }
    return ForEachDictAsEntityAttr(entities, src_schema, target_schema,
                                   *src_dict, *target_entity, callback);
  }

  return ForEachEntityAttr(entities, src_schema, target_schema,
                           std::get<ObjectSchemaInfo>(src_info), target_info,
                           callback);
}

absl::Status DeepCastHelper::ForEachListItems(
    const DataSliceImpl& lists, const DataItem& src_item_schema,
    const DataItem& target_item_schema, ChildCallback callback) {
  ASSIGN_OR_RETURN(
      arolla::DenseArray<int64_t> list_presence,
      src_db_.GetListSize(lists, src_fb_, /*return_zero_for_unset=*/false));
  // Covers both empty `lists` slices and list IDs that are all unset in
  // `src_db_`.
  if (list_presence.IsAllMissing()) {
    return callback(ListTransition{.src_item_schema = src_item_schema,
                                   .target_item_schema = target_item_schema});
  }
  DataSliceImpl present_lists = lists;
  if (!list_presence.IsAllPresent()) {
    DataSliceImpl mask = DataSliceImpl::Create(
        arolla::DenseArrayHasOp()(std::move(list_presence)));
    ASSIGN_OR_RETURN(present_lists, PresenceAndOp()(lists, mask));
  }
  ASSIGN_OR_RETURN(
      (auto [items, edge]),
      src_db_.ExplodeLists(present_lists, DataBagImpl::ListRange(), src_fb_));
  return callback(ListTransition{.present_lists = std::move(present_lists),
                                 .items = std::move(items),
                                 .edge = std::move(edge),
                                 .src_item_schema = src_item_schema,
                                 .target_item_schema = target_item_schema});
}

absl::Status DeepCastHelper::ForEachDictEntries(
    const DataSliceImpl& dicts, const DataItem& src_keys_schema,
    const DataItem& src_values_schema, const DataItem& target_keys_schema,
    const DataItem& target_values_schema, ChildCallback callback) {
  ASSIGN_OR_RETURN((auto [keys, edge]), src_db_.GetDictKeys(dicts, src_fb_));
  // Covers both empty `dicts` slices and dicts with no entries.
  if (keys.size() == 0) {
    return callback(
        DictTransition{.src_keys_schema = src_keys_schema,
                       .src_values_schema = src_values_schema,
                       .target_keys_schema = target_keys_schema,
                       .target_values_schema = target_values_schema});
  }
  ASSIGN_OR_RETURN(
      ObjectIdArray expanded_dicts_arr,
      arolla::DenseArrayExpandOp()(&eval_ctx_, dicts.values<ObjectId>(), edge));
  DataSliceImpl expanded_dicts = DataSliceImpl::CreateObjectsDataSlice(
      std::move(expanded_dicts_arr), dicts.allocation_ids());
  ASSIGN_OR_RETURN(DataSliceImpl values,
                   src_db_.GetFromDict(expanded_dicts, keys, src_fb_));
  return callback(DictTransition{.expanded_dicts = std::move(expanded_dicts),
                                 .keys = std::move(keys),
                                 .values = std::move(values),
                                 .src_keys_schema = src_keys_schema,
                                 .src_values_schema = src_values_schema,
                                 .target_keys_schema = target_keys_schema,
                                 .target_values_schema = target_values_schema});
}

absl::Status DeepCastHelper::ForEachDictAsEntityAttr(
    const DataSliceImpl& dicts, const DataItem& src_schema,
    const DataItem& target_schema, const DictSchemaInfo& src_dict,
    const ObjectSchemaInfo& target_entity, ChildCallback callback) {
  if (src_dict.keys_schema != schema::kString &&
      src_dict.keys_schema != schema::kObject &&
      src_dict.keys_schema != schema::kNone) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "cannot cast dict schema %v with keys schema %v to entity schema %v; "
        "dict keys schema must be STRING, OBJECT, or NONE",
        src_schema, src_dict.keys_schema, target_schema));
  }
  // When target entity has no attributes, `GetFromDict` is not called below, so
  // validate that all present items are dicts directly. Fall back to a per-item
  // check if `ContainsOnlyDicts()` returns false, since dense big-alloc slices
  // may carry unpruned non-dict `AllocationId`s.
  if (target_entity.attr_names.empty() && !dicts.ContainsOnlyDicts()) {
    bool all_dicts = true;
    dicts.values<ObjectId>().ForEachPresent(
        [&](int64_t /*idx*/, ObjectId id) { all_dicts &= id.IsDict(); });
    if (!all_dicts) {
      return absl::FailedPreconditionError("dicts expected");
    }
  }
  for (const DataItem& name_item : target_entity.attr_names) {
    absl::string_view attr_name = name_item.value<arolla::Text>().view();
    ASSIGN_OR_RETURN(DataItem target_attr_schema,
                     target_schema_db_.GetSchemaAttr(target_schema, attr_name,
                                                     target_schema_fb_));
    DataSliceImpl values;
    if (dicts.size() > 0) {
      ASSIGN_OR_RETURN(
          values,
          src_db_.GetFromDict(
              dicts, DataSliceImpl::Create(dicts.size(), name_item), src_fb_));
    }
    RETURN_IF_ERROR(callback(EntityAttrTransition{
        .objects = dicts,
        .attr_name = attr_name,
        .values = std::move(values),
        .src_attr_schema = src_dict.values_schema,
        .target_attr_schema = std::move(target_attr_schema)}));
  }
  return absl::OkStatus();
}

absl::Status DeepCastHelper::ForEachEntityAttr(
    const DataSliceImpl& entities, const DataItem& src_schema,
    const DataItem& target_schema, const ObjectSchemaInfo& src_entity,
    const EntitySchemaInfo& target_info, ChildCallback callback) {
  const auto* target_entity = std::get_if<ObjectSchemaInfo>(&target_info);
  if (target_entity == nullptr) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "cannot cast entity schema %v to %s schema %v", src_schema,
        SchemaKindName(target_info), target_schema));
  }
  absl::flat_hash_set<absl::string_view> target_attr_names;
  target_attr_names.reserve(target_entity->attr_names.size());
  for (const DataItem& name_item : target_entity->attr_names) {
    target_attr_names.insert(name_item.value<arolla::Text>().view());
  }
  std::vector<absl::string_view> both_sides_attr_names;
  both_sides_attr_names.reserve(src_entity.attr_names.size());
  for (const DataItem& name_item : src_entity.attr_names) {
    absl::string_view attr_name = name_item.value<arolla::Text>().view();
    if (target_attr_names.erase(attr_name) == 0) {
      if (!params_.allow_removing_attrs) {
        return absl::InvalidArgumentError(absl::StrFormat(
            "cannot cast schema %v to %v: attribute '%s' is missing in "
            "target schema",
            src_schema, target_schema, attr_name));
      }
      continue;
    }
    both_sides_attr_names.push_back(attr_name);
  }
  if (!params_.allow_new_attrs && !target_attr_names.empty()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "cannot cast schema %v to %v: attribute '%s' is missing in source "
        "schema",
        src_schema, target_schema, *absl::c_min_element(target_attr_names)));
  }
  for (absl::string_view attr_name : both_sides_attr_names) {
    ASSIGN_OR_RETURN(DataItem target_attr_schema,
                     target_schema_db_.GetSchemaAttr(target_schema, attr_name,
                                                     target_schema_fb_));
    ASSIGN_OR_RETURN(DataItem src_attr_schema,
                     src_db_.GetSchemaAttr(src_schema, attr_name, src_fb_));
    DataSliceImpl values;
    if (entities.size() > 0) {
      ASSIGN_OR_RETURN(values, src_db_.GetAttr(entities, attr_name, src_fb_));
    }
    RETURN_IF_ERROR(callback(EntityAttrTransition{
        .objects = entities,
        .attr_name = attr_name,
        .values = std::move(values),
        .src_attr_schema = std::move(src_attr_schema),
        .target_attr_schema = std::move(target_attr_schema)}));
  }
  return absl::OkStatus();
}

}  // namespace koladata::internal::deep_cast_internal
