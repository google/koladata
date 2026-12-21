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
#ifndef KOLADATA_INTERNAL_OP_UTILS_DEEP_CAST_HELPER_H_
#define KOLADATA_INTERNAL_OP_UTILS_DEEP_CAST_HELPER_H_

#include <optional>
#include <variant>

#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "arolla/dense_array/edge.h"
#include "arolla/qexpr/eval_context.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/op_utils/group_by_utils.h"
#include "koladata/internal/op_utils/schema_info.h"

namespace koladata::internal {

struct DeepCastParams {
  // If true, target entity schemas may omit attributes present in source
  // schemas; omitted attributes are dropped from the result.
  bool allow_removing_attrs = false;
  // If true, target entity schemas may add attributes not present in source
  // schemas; added attributes are left unset (missing) in the result.
  bool allow_new_attrs = false;
  // If true, dicts with STRING, NONE, or OBJECT (ignoring non-STRING keys)
  // keys can be cast to entity schemas by looking up entity attribute names as
  // dict keys.
  bool allow_dict_as_entity = false;
};

namespace deep_cast_internal {

// Read-only vectorized traversal helper for DeepCastOp that aligns source
// data/schemas in `src_db` with target schemas in `target_schema_db` (or
// `schema::kObject` for recursive OBJECT conversion).
//
// Analogous to `vectorized_traverser_internal::VectorizedTraverseHelper`,
// specialized for paired two-schema deep casting:
// - Includes primitive attributes/items/entries so the caller can cast & write.
// - Preserves `DenseArrayEdge` for lists (filtering unset lists) and expanded
//   dict handles for dicts.
// - Aligns dict-as-entity via target-driven `GetFromDict`.
// - Splits big-allocation OBJECT slices by attribute schema so every
//   `EntityAttrTransition` has a uniform `(src_attr_schema,
//   target_attr_schema)`.
// - `NoFollow` schemas are not supported.
//
// Shared input contract across traversal methods:
// - Input object/entity/schema slices must be dense `ObjectId` slices (no
//   missing elements, no primitives). Empty (`size() == 0`) slices are allowed.
// - Struct schema `DataItem` arguments must be non-`NoFollow` struct schemas.
class DeepCastHelper {
 public:
  // A group of OBJECT items sharing a schema allocation (or uniform schema).
  struct ObjectGroup {
    enum class Kind {
      kUniform,   // All `objects` share `schema` (struct ObjectId).
      kBigAlloc,  // `schemas` are per-object entity schemas from one big alloc.
    };
    Kind kind;
    DataSliceImpl objects;
    DataItem schema;        // Set when kind == kUniform.
    DataSliceImpl schemas;  // Set when kind == kBigAlloc.
  };

  struct ListTransition {
    DataSliceImpl
        present_lists;    // Empty if input lists are empty or all unset.
    DataSliceImpl items;  // Empty if input lists are empty or all unset.
    std::optional<arolla::DenseArrayEdge> edge;  // nullopt if empty/unset.
    DataItem src_item_schema;
    DataItem target_item_schema;
  };

  struct DictTransition {
    DataSliceImpl
        expanded_dicts;    // Empty if input dicts are empty or have no entries.
    DataSliceImpl keys;    // Empty if input dicts are empty or have no entries.
    DataSliceImpl values;  // Empty if input dicts are empty or have no entries.
    DataItem src_keys_schema;
    DataItem src_values_schema;
    DataItem target_keys_schema;
    DataItem target_values_schema;
  };

  struct EntityAttrTransition {
    DataSliceImpl objects;  // Empty for static schema-only validation.
    // Points into a temporary attribute-name buffer owned by the traversal
    // method; do not retain beyond the `ChildCallback` invocation.
    absl::string_view attr_name;
    DataSliceImpl
        values;  // Aligned with `objects` (empty if `objects` is empty).
    DataItem src_attr_schema;
    DataItem target_attr_schema;
  };

  using ChildTransition =
      std::variant<ListTransition, DictTransition, EntityAttrTransition>;
  using ObjectGroupCallback = absl::FunctionRef<absl::Status(ObjectGroup)>;
  using ChildCallback = absl::FunctionRef<absl::Status(const ChildTransition&)>;

  // `src_db`/`src_fb` hold source data and source schemas;
  // `target_schema_db`/`target_schema_fb` hold target schemas (not the output
  // DataBag where casted data is written). Both DataBags and fallback spans
  // must outlive this helper.
  DeepCastHelper(const DataBagImpl& src_db, DataBagImpl::FallbackSpan src_fb,
                 const DataBagImpl& target_schema_db,
                 DataBagImpl::FallbackSpan target_schema_fb,
                 DeepCastParams params)
      : src_db_(src_db),
        src_fb_(src_fb),
        target_schema_db_(target_schema_db),
        target_schema_fb_(target_schema_fb),
        params_(params) {}

  DeepCastHelper(const DeepCastHelper&) = delete;
  DeepCastHelper& operator=(const DeepCastHelper&) = delete;

  // Returns true if `params_.allow_dict_as_entity` is enabled, `src_schema` is
  // a dict schema in `src_db`, and `target_schema` is an entity schema in
  // `target_schema_db`.
  //
  // Precondition: `src_schema` is a non-`NoFollow` struct schema, and
  // `target_schema` is a non-`NoFollow` struct schema or `schema::kObject`.
  absl::StatusOr<bool> IsDictAsEntity(const DataItem& src_schema,
                                      const DataItem& target_schema) const;

  // Resolves `__schema__` for `objects`, splits by schema allocation
  // (splitting any schema allocation containing container schema attributes
  // into uniform schemas), and invokes `callback` for each group. Returns
  // `OkStatus()` without invoking `callback` if `objects.size() == 0`.
  //
  // Precondition: `objects` is a dense `ObjectId` slice (or empty).
  absl::Status ForEachObjectGroup(DataSliceImpl objects,
                                  ObjectGroupCallback callback);

  // Enumerates aligned child transitions for big-allocation OBJECT entities.
  // Returns `OkStatus()` without invoking `callback` if `objects.size() == 0`.
  //
  // Preconditions:
  // - `objects` and `object_schemas` are equal-size dense `ObjectId` slices
  //   (or both empty). When non-empty, they must come from an
  //   `ObjectGroup::Kind::kBigAlloc` group (`object_schemas` are entity schemas
  //   — not list or dict schemas — from a single big allocation, as guaranteed
  //   by `ForEachObjectGroup`).
  // - `target_schema` is a non-`NoFollow` struct schema or `schema::kObject`.
  absl::Status ForEachChildOfObjects(const DataSliceImpl& objects,
                                     const DataSliceImpl& object_schemas,
                                     const DataItem& target_schema,
                                     ChildCallback callback);

  // Enumerates aligned child transitions for a uniform struct `src_schema`
  // matched against `target_schema` (struct or `schema::kObject`). When
  // `entities` is empty (`size() == 0`), performs static schema-only validation
  // (transitions carry empty object/list/dict slices).
  //
  // Preconditions:
  // - `entities` is a dense `ObjectId` slice (or empty).
  // - `src_schema` is a non-`NoFollow` struct schema.
  // - `target_schema` is a non-`NoFollow` struct schema or `schema::kObject`.
  absl::Status ForEachChildOfEntities(const DataSliceImpl& entities,
                                      const DataItem& src_schema,
                                      const DataItem& target_schema,
                                      ChildCallback callback);

 private:
  absl::Status ForEachListItems(const DataSliceImpl& lists,
                                const DataItem& src_item_schema,
                                const DataItem& target_item_schema,
                                ChildCallback callback);

  absl::Status ForEachDictEntries(const DataSliceImpl& dicts,
                                  const DataItem& src_keys_schema,
                                  const DataItem& src_values_schema,
                                  const DataItem& target_keys_schema,
                                  const DataItem& target_values_schema,
                                  ChildCallback callback);

  absl::Status ForEachDictAsEntityAttr(const DataSliceImpl& dicts,
                                       const DataItem& src_schema,
                                       const DataItem& target_schema,
                                       const DictSchemaInfo& src_dict,
                                       const ObjectSchemaInfo& target_entity,
                                       ChildCallback callback);

  absl::Status ForEachEntityAttr(const DataSliceImpl& entities,
                                 const DataItem& src_schema,
                                 const DataItem& target_schema,
                                 const ObjectSchemaInfo& src_entity,
                                 const EntitySchemaInfo& target_info,
                                 ChildCallback callback);

  const DataBagImpl& src_db_;
  DataBagImpl::FallbackSpan src_fb_;
  const DataBagImpl& target_schema_db_;
  DataBagImpl::FallbackSpan target_schema_fb_;
  DeepCastParams params_;
  arolla::EvaluationContext eval_ctx_;
  ObjectsGroupBy group_by_;
};

}  // namespace deep_cast_internal
}  // namespace koladata::internal

#endif  // KOLADATA_INTERNAL_OP_UTILS_DEEP_CAST_HELPER_H_
