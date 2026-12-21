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
#ifndef KOLADATA_INTERNAL_OP_UTILS_DEEP_CAST_H_
#define KOLADATA_INTERNAL_OP_UTILS_DEEP_CAST_H_

#include <optional>

#include "absl/base/attributes.h"
#include "absl/base/nullability.h"
#include "absl/functional/function_ref.h"
#include "absl/status/statusor.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/op_utils/deep_cast_helper.h"  // IWYU pragma: export

namespace koladata::internal {

// Deeply casts a slice (and all reachable objects) from `schema` in `databag`
// to `target_schema` in `target_schema_databag`, populating `new_databag` with
// the cast data and schemas in a single vectorized BFS pass.
//
// Supports:
// - Struct `target_schema` (non-implicit, non-`NoFollow` ObjectId; requires
//   non-null `target_schema_databag`): casts reachable objects according to
//   `target_schema`, applies recursive OBJECT conversion at any nested
//   `schema::kObject` targets, extracts the target schema graph from
//   `target_schema_databag`, and extracts passthrough `SCHEMA` values from
//   `databag`.
// - `schema::kObject` `target_schema` (`target_schema_databag` may be null):
//   recursively converts reachable entities to objects with implicit schemas
//   whose attribute schemas are `OBJECT`, lists to `LIST[OBJECT]`, and dicts to
//   `DICT[OBJECT, OBJECT]`. Primitives and `DType` schemas pass through, while
//   `ITEMID` schemas and struct `SCHEMA` values are rejected. Empty/all-missing
//   struct slices cast to `OBJECT` skip nested schema-only `NoFollow`
//   validation.
//
// `NoFollow` schemas (in source or target) are rejected. ObjectIds are
// preserved except dicts cast to entities, which receive deterministic entity
// UUIDs derived from each dict ObjectId.
class DeepCastOp {
 public:
  // Checks whether `from_schema` is statically allowed to be cast to
  // `to_schema` (matching `DeepSchemaCompatibleOp::CompatibleCallback`).
  using AreSchemasCompatible =
      absl::FunctionRef<bool(const DataItem&, const DataItem&)>;

  // Casts a data slice from `src_schema` to `target_schema` for non-struct,
  // non-`OBJECT` targets (struct and `OBJECT` targets are validated directly by
  // `DeepCastOp` and do not invoke this callback). Defaults to
  // `schema::CastDataTo`.
  using CastingCallback = absl::FunctionRef<absl::StatusOr<DataSliceImpl>(
      const DataSliceImpl&, const DataItem&, const DataItem&)>;

  explicit DeepCastOp(
      DataBagImpl* absl_nonnull new_databag, DeepCastParams params,
      AreSchemasCompatible are_schemas_compatible ABSL_ATTRIBUTE_LIFETIME_BOUND,
      std::optional<CastingCallback> cast_data_cb
          ABSL_ATTRIBUTE_LIFETIME_BOUND = std::nullopt)
      : new_databag_(new_databag),
        params_(params),
        are_schemas_compatible_(are_schemas_compatible),
        cast_data_cb_(cast_data_cb) {}

  absl::StatusOr<DataSliceImpl> operator()(
      const DataSliceImpl& ds, const DataItem& schema,
      const DataBagImpl& databag, DataBagImpl::FallbackSpan fallbacks,
      const DataItem& target_schema,
      const DataBagImpl* absl_nullable target_schema_databag,
      DataBagImpl::FallbackSpan target_schema_fallbacks) const;

  absl::StatusOr<DataItem> operator()(
      const DataItem& item, const DataItem& schema, const DataBagImpl& databag,
      DataBagImpl::FallbackSpan fallbacks, const DataItem& target_schema,
      const DataBagImpl* absl_nullable target_schema_databag,
      DataBagImpl::FallbackSpan target_schema_fallbacks) const;

 private:
  DataBagImpl* absl_nonnull new_databag_;
  DeepCastParams params_;
  AreSchemasCompatible are_schemas_compatible_;
  std::optional<CastingCallback> cast_data_cb_;
};

}  // namespace koladata::internal

#endif  // KOLADATA_INTERNAL_OP_UTILS_DEEP_CAST_H_
