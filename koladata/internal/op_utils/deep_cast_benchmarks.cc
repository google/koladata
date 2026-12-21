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
#include <cstdint>
#include <string>
#include <utility>

#include "benchmark/benchmark.h"
#include "absl/log/check.h"
#include "absl/strings/str_cat.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/edge.h"
#include "arolla/util/text.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/op_utils/deep_cast.h"
#include "koladata/internal/op_utils/deep_op_benchmarks_util.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/schema_utils.h"
#include "koladata/internal/uuid_object.h"

namespace koladata::internal {
namespace {

bool BenchmarkCompatible(const DataItem& from, const DataItem& to) {
  if (from == schema::kObject || to == schema::kObject) {
    return true;
  }
  if (to.is_struct_schema()) {
    return from.is_struct_schema() || from == schema::kNone;
  }
  return schema::IsImplicitlyCastableTo(from, to);
}

void RunDeepCast(benchmark::State& state, DataSliceImpl& ds,
                 DataItem& src_schema, DataBagImplPtr& src_db,
                 DataBagImpl::FallbackSpan src_fallbacks,
                 DataItem& target_schema, DataBagImplPtr& target_schema_db,
                 DataBagImpl::FallbackSpan target_schema_fallbacks,
                 DeepCastParams params = {}) {
  while (state.KeepRunning()) {
    benchmark::DoNotOptimize(ds);
    benchmark::DoNotOptimize(src_schema);
    benchmark::DoNotOptimize(src_db);
    benchmark::DoNotOptimize(src_fallbacks);
    benchmark::DoNotOptimize(target_schema);
    benchmark::DoNotOptimize(target_schema_db);
    benchmark::DoNotOptimize(target_schema_fallbacks);
    DataBagImplPtr result_db = DataBagImpl::CreateEmptyDatabag();
    auto res = DeepCastOp(result_db.get(), params, BenchmarkCompatible)(
        ds, src_schema, *src_db, src_fallbacks, target_schema,
        target_schema_db.get(), target_schema_fallbacks);
    CHECK_OK(res.status());
    benchmark::DoNotOptimize(res);
    benchmark::DoNotOptimize(result_db);
  }
}

void RunIdentityCast(benchmark::State& state, DataSliceImpl& ds,
                     DataItem& schema, DataBagImplPtr& db,
                     DataBagImpl::FallbackSpan fallbacks) {
  RunDeepCast(state, ds, schema, db, fallbacks, schema, db, fallbacks);
}

void RunToObjectCast(benchmark::State& state, DataSliceImpl& ds,
                     DataItem& schema, DataBagImplPtr& db,
                     DataBagImpl::FallbackSpan fallbacks) {
  DataItem object_schema(schema::kObject);
  DataBagImplPtr null_db;
  RunDeepCast(state, ds, schema, db, fallbacks, object_schema, null_db, {});
}

void RunCastingBenchmarks(benchmark::State& state, DataSliceImpl& ds,
                          DataItem& src_schema, DataBagImplPtr& src_db,
                          DataBagImpl::FallbackSpan src_fallbacks,
                          DataItem& target_schema,
                          DataBagImplPtr& target_schema_db,
                          DataBagImpl::FallbackSpan target_schema_fallbacks) {
  RunDeepCast(state, ds, src_schema, src_db, src_fallbacks, target_schema,
              target_schema_db, target_schema_fallbacks);
}

// Shared deep-graph benchmarks (matching extract_benchmarks,
// deep_clone_benchmarks, and deep_schema_compatible_benchmarks).
// Note: BM_DisjointChainsObjects and BM_DAGObjects are omitted because their
// leaf attributes have ITEMID schema, which cannot be cast to OBJECT.
void BM_DisjointChains(benchmark::State& state) {
  benchmarks_utils::BM_DisjointChains(state, RunIdentityCast);
}
BENCHMARK(BM_DisjointChains)->Apply(benchmarks_utils::kBenchmarkFn);

void BM_DisjointChainsToObject(benchmark::State& state) {
  benchmarks_utils::BM_DisjointChains(state, RunToObjectCast);
}
BENCHMARK(BM_DisjointChainsToObject)->Apply(benchmarks_utils::kBenchmarkFn);

void BM_DAG(benchmark::State& state) {
  benchmarks_utils::BM_DAG(state, RunIdentityCast);
}
BENCHMARK(BM_DAG)->Apply(benchmarks_utils::kLayersBenchmarkFn);

void BM_DAGToObject(benchmark::State& state) {
  benchmarks_utils::BM_DAG(state, RunToObjectCast);
}
BENCHMARK(BM_DAGToObject)->Apply(benchmarks_utils::kLayersBenchmarkFn);

void BM_ObjectsInGroupsToObject(benchmark::State& state) {
  benchmarks_utils::BM_ObjectsInGroups(state, RunToObjectCast);
}
BENCHMARK(BM_ObjectsInGroupsToObject)
    ->Apply(benchmarks_utils::kObjectsInGroupsBenchmarkFn);

void BM_TreeShapedIntToFloat(benchmark::State& state) {
  benchmarks_utils::BM_TreeShapedIntToFloat(state, RunCastingBenchmarks);
}
BENCHMARK(BM_TreeShapedIntToFloat)->Apply(benchmarks_utils::kTreesBenchmarkFn);

// DeepCastOp-specific benchmarks with present primitive payloads, dict-as-
// entity remapping, implicit-schema OBJECT -> entity, and nested containers.
DataSliceImpl MakeInt32Slice(int64_t size, int32_t offset) {
  arolla::DenseArrayBuilder<int32_t> vals(size);
  for (int64_t i = 0; i < size; ++i) {
    vals.Set(i, static_cast<int32_t>(i) + offset);
  }
  return DataSliceImpl::Create(std::move(vals).Build());
}

struct CastFixture {
  DataBagImplPtr db;
  DataSliceImpl values;
  DataItem src_schema;
  DataItem target_schema;
};

CastFixture MakeFlatEntities(int64_t size, int num_attrs) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_schema(AllocateExplicitSchema());
  DataItem target_schema(AllocateExplicitSchema());
  DataSliceImpl objs = DataSliceImpl::AllocateEmptyObjects(size);

  for (int a = 0; a < num_attrs; ++a) {
    std::string attr = absl::StrCat("attr_", a);
    CHECK_OK(db->SetSchemaAttr(src_schema, attr, DataItem(schema::kInt32)));
    CHECK_OK(
        db->SetSchemaAttr(target_schema, attr, DataItem(schema::kFloat64)));
    CHECK_OK(db->SetAttr(objs, attr, MakeInt32Slice(size, a)));
  }
  return {.db = std::move(db),
          .values = std::move(objs),
          .src_schema = std::move(src_schema),
          .target_schema = std::move(target_schema)};
}

CastFixture MakeDictsAsEntities(int64_t size, int num_attrs) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  auto src_schema =
      db->CreateDictSchema(DataItem(schema::kString), DataItem(schema::kInt32));
  CHECK_OK(src_schema.status());
  DataItem target_schema(AllocateExplicitSchema());
  DataSliceImpl dicts =
      DataSliceImpl::ObjectsFromAllocation(AllocateDicts(size), size);

  for (int a = 0; a < num_attrs; ++a) {
    std::string attr = absl::StrCat("attr_", a);
    CHECK_OK(
        db->SetSchemaAttr(target_schema, attr, DataItem(schema::kFloat64)));
    DataSliceImpl keys =
        DataSliceImpl::Create(size, DataItem(arolla::Text(std::move(attr))));
    CHECK_OK(db->SetInDict(dicts, keys, MakeInt32Slice(size, a)));
  }
  return {.db = std::move(db),
          .values = std::move(dicts),
          .src_schema = *std::move(src_schema),
          .target_schema = std::move(target_schema)};
}

CastFixture MakeImplicitSchemaObjects(int64_t size, int num_attrs) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataSliceImpl objs = DataSliceImpl::AllocateEmptyObjects(size);
  auto schemas = CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
      objs, schema::kImplicitSchemaSeed);
  CHECK_OK(schemas.status());
  CHECK_OK(db->SetAttr(objs, schema::kSchemaAttr, *schemas));
  DataItem target_schema(AllocateExplicitSchema());

  for (int a = 0; a < num_attrs; ++a) {
    std::string attr = absl::StrCat("attr_", a);
    CHECK_OK(db->SetSchemaAttr(*schemas, attr, DataItem(schema::kInt32)));
    CHECK_OK(
        db->SetSchemaAttr(target_schema, attr, DataItem(schema::kFloat64)));
    CHECK_OK(db->SetAttr(objs, attr, MakeInt32Slice(size, a)));
  }
  return {.db = std::move(db),
          .values = std::move(objs),
          .src_schema = DataItem(schema::kObject),
          .target_schema = std::move(target_schema)};
}

CastFixture MakeNestedContainers(int64_t size, int list_len, int dict_len) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_child_s(AllocateExplicitSchema());
  DataItem dst_child_s(AllocateExplicitSchema());
  CHECK_OK(db->SetSchemaAttr(src_child_s, "v", DataItem(schema::kInt32)));
  CHECK_OK(db->SetSchemaAttr(dst_child_s, "v", DataItem(schema::kFloat64)));

  auto src_list_s = db->CreateListSchema(src_child_s);
  auto dst_list_s = db->CreateListSchema(dst_child_s);
  auto src_dict_s =
      db->CreateDictSchema(DataItem(schema::kString), DataItem(schema::kInt32));
  auto dst_dict_s = db->CreateDictSchema(DataItem(schema::kString),
                                         DataItem(schema::kFloat64));
  CHECK_OK(src_list_s.status());
  CHECK_OK(dst_list_s.status());
  CHECK_OK(src_dict_s.status());
  CHECK_OK(dst_dict_s.status());

  DataItem src_root_s(AllocateExplicitSchema());
  DataItem dst_root_s(AllocateExplicitSchema());
  CHECK_OK(db->SetSchemaAttr(src_root_s, "items", *src_list_s));
  CHECK_OK(db->SetSchemaAttr(src_root_s, "meta", *src_dict_s));
  CHECK_OK(db->SetSchemaAttr(dst_root_s, "items", *dst_list_s));
  CHECK_OK(db->SetSchemaAttr(dst_root_s, "meta", *dst_dict_s));

  DataSliceImpl roots = DataSliceImpl::AllocateEmptyObjects(size);
  DataSliceImpl lists =
      DataSliceImpl::ObjectsFromAllocation(AllocateLists(size), size);
  DataSliceImpl dicts =
      DataSliceImpl::ObjectsFromAllocation(AllocateDicts(size), size);
  DataSliceImpl children = DataSliceImpl::AllocateEmptyObjects(size * list_len);
  CHECK_OK(db->SetAttr(children, "v", MakeInt32Slice(size * list_len, 0)));

  arolla::DenseArrayBuilder<int64_t> splits(size + 1);
  for (int64_t i = 0; i <= size; ++i) {
    splits.Set(i, i * list_len);
  }
  auto edge =
      arolla::DenseArrayEdge::FromSplitPoints(std::move(splits).Build());
  CHECK_OK(edge.status());
  CHECK_OK(db->ExtendLists(lists, children, *edge));

  for (int k = 0; k < dict_len; ++k) {
    DataSliceImpl keys = DataSliceImpl::Create(
        size, DataItem(arolla::Text(absl::StrCat("k_", k))));
    CHECK_OK(db->SetInDict(dicts, keys, MakeInt32Slice(size, k)));
  }
  CHECK_OK(db->SetAttr(roots, "items", lists));
  CHECK_OK(db->SetAttr(roots, "meta", dicts));

  return {.db = std::move(db),
          .values = std::move(roots),
          .src_schema = std::move(src_root_s),
          .target_schema = std::move(dst_root_s)};
}

void BM_FlatEntitiesIntToFloat(benchmark::State& state) {
  int64_t size = state.range(0);
  CastFixture f = MakeFlatEntities(size, /*num_attrs=*/5);
  RunDeepCast(state, f.values, f.src_schema, f.db, {}, f.target_schema, f.db,
              {});
  state.SetItemsProcessed(state.iterations() * size);
}
BENCHMARK(BM_FlatEntitiesIntToFloat)->Arg(1)->Arg(100)->Arg(10'000);

void BM_DictAsEntity(benchmark::State& state) {
  int64_t size = state.range(0);
  CastFixture f = MakeDictsAsEntities(size, /*num_attrs=*/5);
  RunDeepCast(state, f.values, f.src_schema, f.db, {}, f.target_schema, f.db,
              {}, {.allow_dict_as_entity = true});
  state.SetItemsProcessed(state.iterations() * size);
}
BENCHMARK(BM_DictAsEntity)->Arg(1)->Arg(100)->Arg(10'000);

void BM_ImplicitSchemaObjectsToEntity(benchmark::State& state) {
  int64_t size = state.range(0);
  CastFixture f = MakeImplicitSchemaObjects(size, /*num_attrs=*/5);
  RunDeepCast(state, f.values, f.src_schema, f.db, {}, f.target_schema, f.db,
              {});
  state.SetItemsProcessed(state.iterations() * size);
}
BENCHMARK(BM_ImplicitSchemaObjectsToEntity)->Arg(1)->Arg(100)->Arg(10'000);

void BM_NestedContainers(benchmark::State& state) {
  int64_t size = state.range(0);
  CastFixture f = MakeNestedContainers(size, /*list_len=*/4, /*dict_len=*/4);
  RunDeepCast(state, f.values, f.src_schema, f.db, {}, f.target_schema, f.db,
              {});
  state.SetItemsProcessed(state.iterations() * size);
}
BENCHMARK(BM_NestedContainers)->Arg(1)->Arg(100)->Arg(10'000);

void BM_NestedContainersToObject(benchmark::State& state) {
  int64_t size = state.range(0);
  CastFixture f = MakeNestedContainers(size, /*list_len=*/4, /*dict_len=*/4);
  RunToObjectCast(state, f.values, f.src_schema, f.db, {});
  state.SetItemsProcessed(state.iterations() * size);
}
BENCHMARK(BM_NestedContainersToObject)->Arg(1)->Arg(100)->Arg(10'000);

}  // namespace
}  // namespace koladata::internal
