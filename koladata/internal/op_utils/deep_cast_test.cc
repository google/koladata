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
#include <initializer_list>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_macros.h"
#include "absl/status/status_matchers.h"
#include "absl/status/statusor.h"
#include "absl/types/span.h"
#include "arolla/memory/optional_value.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/text.h"
#include "koladata/internal/casting.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/schema_utils.h"
#include "koladata/internal/testing/deep_op_utils.h"
#include "koladata/internal/testing/matchers.h"
#include "koladata/internal/uuid_object.h"

namespace koladata::internal {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::koladata::internal::testing::DataBagEqual;
using ::koladata::internal::testing::DataItemWith;
using ::koladata::internal::testing::IsEquivalentTo;
using ::koladata::internal::testing::deep_op_utils::DbParam;
using ::koladata::internal::testing::deep_op_utils::DeepOpTest;
using ::koladata::internal::testing::deep_op_utils::kFallbackDb;
using ::koladata::internal::testing::deep_op_utils::kMainDb;
using ::koladata::internal::testing::deep_op_utils::test_param_values;
using ::testing::AllOf;
using ::testing::Each;
using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::Matcher;
using ::testing::Property;

bool TestCompatible(const DataItem& from, const DataItem& to) {
  if (from == schema::kObject || to == schema::kObject) {
    return true;
  }
  if (to.is_struct_schema()) {
    return from.is_struct_schema() || from == schema::kNone;
  }
  if ((to == schema::kString && from == schema::kInt32) ||
      (to == schema::kInt32 && from == schema::kString)) {
    return true;
  }
  return schema::IsImplicitlyCastableTo(from, to);
}

DataSliceImpl Slice(std::initializer_list<DataItem> items) {
  return DataSliceImpl::Create(absl::Span<const DataItem>(items));
}

DataItem TextItem(const char* s) { return DataItem(arolla::Text(s)); }

absl::Status SetObjectEntitySchema(
    DataBagImpl& db, const DataItem& obj,
    std::initializer_list<std::string_view> attr_names = {}) {
  ASSIGN_OR_RETURN(DataItem impl_s,
                   CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
                       obj, schema::kImplicitSchemaSeed));
  RETURN_IF_ERROR(db.SetAttr(obj, schema::kSchemaAttr, impl_s));
  for (std::string_view attr : attr_names) {
    RETURN_IF_ERROR(db.SetSchemaAttr(impl_s, attr, DataItem(schema::kObject)));
  }
  return absl::OkStatus();
}

absl::Status SetObjectListSchema(DataBagImpl& db, const DataItem& lst) {
  ASSIGN_OR_RETURN(DataItem obj_list_s,
                   db.CreateListSchema(DataItem(schema::kObject)));
  return db.SetAttr(lst, schema::kSchemaAttr, obj_list_s);
}

absl::Status SetObjectDictSchema(DataBagImpl& db, const DataItem& dct) {
  ASSIGN_OR_RETURN(DataItem obj_dict_s,
                   db.CreateDictSchema(DataItem(schema::kObject),
                                       DataItem(schema::kObject)));
  return db.SetAttr(dct, schema::kSchemaAttr, obj_dict_s);
}

Matcher<DataItem> IsEntityUuid() {
  return DataItemWith<ObjectId>(AllOf(Property(&ObjectId::IsUuid, true),
                                      Property(&ObjectId::IsEntity, true)));
}

absl::StatusOr<std::pair<DataSliceImpl, DataSliceImpl>>
AllocateObjectsWithImplicitSchemas(DataBagImpl& db, int64_t size) {
  DataSliceImpl objs = DataSliceImpl::AllocateEmptyObjects(size);
  ASSIGN_OR_RETURN(DataSliceImpl implicit_schemas,
                   CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
                       objs, schema::kImplicitSchemaSeed));
  RETURN_IF_ERROR(db.SetAttr(objs, schema::kSchemaAttr, implicit_schemas));
  return std::make_pair(std::move(objs), std::move(implicit_schemas));
}

template <typename T>
struct CastOutput {
  T values;
  DataBagImplPtr db;
};

template <typename T>
absl::StatusOr<CastOutput<T>> RunCast(
    DbParam db_param, const T& ds, const DataItem& src_schema,
    const DataBagImplPtr& src_db, const DataItem& target_schema,
    const DataBagImplPtr& target_schema_db, DeepCastParams params = {},
    DeepCastOp::AreSchemasCompatible are_schemas_compatible = TestCompatible,
    std::optional<DeepCastOp::CastingCallback> cast_data_cb = std::nullopt) {
  auto split_db =
      [&](const DataBagImplPtr& db, DataBagImplPtr& empty_db,
          std::vector<const DataBagImpl*>& fbs) -> const DataBagImpl* {
    if (db == nullptr) {
      return nullptr;
    }
    empty_db = DataBagImpl::CreateEmptyDatabag();
    fbs.push_back(db_param == kMainDb ? empty_db.get() : db.get());
    return db_param == kMainDb ? db.get() : empty_db.get();
  };
  DataBagImplPtr empty_src;
  DataBagImplPtr empty_target;
  std::vector<const DataBagImpl*> src_fbs;
  std::vector<const DataBagImpl*> target_fbs;
  const DataBagImpl* main_src = split_db(src_db, empty_src, src_fbs);
  const DataBagImpl* main_target =
      split_db(target_schema_db, empty_target, target_fbs);
  DataBagImplPtr result_db = DataBagImpl::CreateEmptyDatabag();
  auto values =
      DeepCastOp(result_db.get(), params, are_schemas_compatible, cast_data_cb)(
          ds, src_schema, *main_src, src_fbs, target_schema, main_target,
          target_fbs);
  if (!values.ok()) {
    return std::move(values).status();
  }
  return CastOutput<T>{.values = *std::move(values),
                       .db = std::move(result_db)};
}

template <typename Base>
class DeepCastTestBase : public Base {
 protected:
  virtual DbParam db_param() const = 0;

  static DataItem AllocateSchema() {
    return DataItem(AllocateExplicitSchema());
  }
  static void SetSchemaTriples(DataBagImpl& db,
                               const DeepOpTest::TriplesT& triples) {
    DeepOpTest::SetSchemaTriples(db, triples);
  }
  static void SetDataTriples(DataBagImpl& db,
                             const DeepOpTest::TriplesT& triples) {
    DeepOpTest::SetDataTriples(db, triples);
  }
  template <typename T>
  static DataSliceImpl CreateSlice(
      absl::Span<const arolla::OptionalValue<T>> values) {
    return DeepOpTest::CreateSlice<T>(values);
  }

  template <typename T>
  absl::StatusOr<CastOutput<T>> Cast(
      const T& ds, const DataItem& src_schema, const DataBagImplPtr& src_db,
      const DataItem& target_schema, const DataBagImplPtr& target_schema_db,
      DeepCastParams params = {},
      DeepCastOp::AreSchemasCompatible are_schemas_compatible = TestCompatible,
      std::optional<DeepCastOp::CastingCallback> cast_data_cb = std::nullopt) {
    return RunCast(db_param(), ds, src_schema, src_db, target_schema,
                   target_schema_db, params, are_schemas_compatible,
                   cast_data_cb);
  }

  template <typename T>
  absl::StatusOr<CastOutput<T>> Cast(
      const T& ds, const DataItem& src_schema, const DataBagImplPtr& db,
      const DataItem& target_schema, DeepCastParams params = {},
      DeepCastOp::AreSchemasCompatible are_schemas_compatible = TestCompatible,
      std::optional<DeepCastOp::CastingCallback> cast_data_cb = std::nullopt) {
    return Cast(ds, src_schema, db, target_schema, db, params,
                are_schemas_compatible, cast_data_cb);
  }

  template <typename T>
  absl::StatusOr<CastOutput<T>> CastToObject(
      const T& ds, const DataItem& src_schema, const DataBagImplPtr& db,
      DeepCastOp::AreSchemasCompatible are_schemas_compatible =
          TestCompatible) {
    return Cast(ds, src_schema, db, DataItem(schema::kObject),
                /*target_schema_db=*/nullptr, {}, are_schemas_compatible);
  }
};

class DeepCastTest : public DeepCastTestBase<DeepOpTest> {
 protected:
  DbParam db_param() const override { return GetParam().db_param; }
};

INSTANTIATE_TEST_SUITE_P(MainOrFallback, DeepCastTest,
                         ::testing::ValuesIn(test_param_values));

class DeepCastDbTest
    : public DeepCastTestBase<::testing::TestWithParam<DbParam>> {
 protected:
  DbParam db_param() const override { return GetParam(); }
};

INSTANTIATE_TEST_SUITE_P(MainOrFallback, DeepCastDbTest,
                         ::testing::Values(kMainDb, kFallbackDb));

TEST_P(DeepCastTest, FlatEntitiesCastAndFilterAndAddAttrs) {
  DataBagImplPtr src_db = DataBagImpl::CreateEmptyDatabag();
  DataBagImplPtr target_schema_db = DataBagImpl::CreateEmptyDatabag();
  DataSliceImpl objs = AllocateEmptyObjects(3);
  DataItem src_schema = AllocateSchema();
  DataItem target_schema = AllocateSchema();

  SetSchemaTriples(*src_db, {{src_schema,
                              {{"x", DataItem(schema::kInt32)},
                               {"drop", DataItem(schema::kString)}}}});
  SetDataTriples(
      *src_db,
      {{objs[0], {{"x", DataItem(1)}, {"drop", DataItem(arolla::Text("a"))}}},
       {objs[1], {{"x", DataItem(2)}, {"drop", DataItem(arolla::Text("b"))}}},
       {objs[2], {{"drop", DataItem(arolla::Text("c"))}}}});
  SetSchemaTriples(*target_schema_db,
                   {{target_schema,
                     {{"x", DataItem(schema::kFloat64)},
                      {"added", DataItem(schema::kInt64)}}}});

  ASSERT_OK_AND_ASSIGN(
      auto res, Cast(objs, src_schema, src_db, target_schema, target_schema_db,
                     {.allow_removing_attrs = true, .allow_new_attrs = true}));

  EXPECT_THAT(res.values, IsEquivalentTo(objs));
  EXPECT_THAT(
      res.db->GetAttr(res.values, "x"),
      IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(2.0), DataItem())));
  EXPECT_THAT(res.db->GetAttr(res.values, "drop"),
              IsOkAndHolds(ElementsAre(DataItem(), DataItem(), DataItem())));
  EXPECT_THAT(res.db->GetSchemaAttr(target_schema, "x"),
              IsOkAndHolds(DataItem(schema::kFloat64)));
  EXPECT_THAT(res.db->GetSchemaAttr(target_schema, "added"),
              IsOkAndHolds(DataItem(schema::kInt64)));
}

TEST_P(DeepCastTest, SameSchemaIdAcrossSeparateBags) {
  DataBagImplPtr src_db = DataBagImpl::CreateEmptyDatabag();
  DataBagImplPtr target_schema_db = DataBagImpl::CreateEmptyDatabag();
  DataItem shared_schema = AllocateSchema();
  DataSliceImpl objs = AllocateEmptyObjects(2);

  SetSchemaTriples(*src_db,
                   {{shared_schema, {{"x", DataItem(schema::kInt32)}}}});
  SetDataTriples(*src_db, {{objs[0], {{"x", DataItem(10)}}},
                           {objs[1], {{"x", DataItem(20)}}}});
  SetSchemaTriples(*target_schema_db,
                   {{shared_schema, {{"x", DataItem(schema::kFloat32)}}}});

  ASSERT_OK_AND_ASSIGN(auto res, Cast(objs, shared_schema, src_db,
                                      shared_schema, target_schema_db));

  EXPECT_THAT(res.values, IsEquivalentTo(objs));
  EXPECT_THAT(res.db->GetAttr(res.values, "x"),
              IsOkAndHolds(ElementsAre(DataItem(10.0f), DataItem(20.0f))));
  EXPECT_THAT(res.db->GetSchemaAttr(shared_schema, "x"),
              IsOkAndHolds(DataItem(schema::kFloat32)));
}

TEST_P(DeepCastTest, SparseStructAndObjectSlicePreservesMissing) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_s = AllocateSchema();
  DataItem target_s = AllocateSchema();
  SetSchemaTriples(*db, {{src_s, {{"x", DataItem(schema::kInt32)}}},
                         {target_s, {{"x", DataItem(schema::kFloat64)}}}});
  DataSliceImpl objs = AllocateEmptyObjects(2);
  SetDataTriples(
      *db, {{objs[0], {{"x", DataItem(1)}}}, {objs[1], {{"x", DataItem(2)}}}});
  ASSERT_OK(
      db->SetAttr(objs, schema::kSchemaAttr, DataSliceImpl::Create(2, src_s)));
  DataSliceImpl sparse = Slice({objs[0], DataItem(), objs[1]});

  for (const DataItem& root_src_schema : {src_s, DataItem(schema::kObject)}) {
    SCOPED_TRACE(root_src_schema);
    ASSERT_OK_AND_ASSIGN(auto res, Cast(sparse, root_src_schema, db, target_s));
    EXPECT_THAT(res.values, IsEquivalentTo(sparse));
    EXPECT_THAT(
        res.db->GetAttr(res.values, "x"),
        IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(), DataItem(2.0))));
    EXPECT_THAT(res.db->GetAttr(res.values, schema::kSchemaAttr),
                IsOkAndHolds(ElementsAre(DataItem(), DataItem(), DataItem())));
  }
}

TEST_P(DeepCastDbTest, BigAllocImplicitSchemaObjectsDeduplicationAndReslicing) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN((auto [objs, implicit_schemas]),
                       AllocateObjectsWithImplicitSchemas(*db, 4));
  SetSchemaTriples(*db,
                   {{implicit_schemas[0], {{"x", DataItem(schema::kInt32)}}},
                    {implicit_schemas[1], {{"x", DataItem(schema::kFloat32)}}},
                    {implicit_schemas[2], {{"x", DataItem(schema::kFloat32)}}},
                    {implicit_schemas[3], {{"x", DataItem(schema::kInt32)}}}});
  SetDataTriples(*db, {{objs[0], {{"x", DataItem(1)}}},
                       {objs[1], {{"x", DataItem(2.5f)}}},
                       {objs[2], {{"x", DataItem(3.5f)}}},
                       {objs[3], {{"x", DataItem(4)}}}});

  ASSERT_OK_AND_ASSIGN(DataItem src_list_s,
                       db->CreateListSchema(DataItem(schema::kObject)));
  DataItem target_item_s = AllocateSchema();
  SetSchemaTriples(*db, {{target_item_s, {{"x", DataItem(schema::kFloat64)}}}});
  ASSERT_OK_AND_ASSIGN(DataItem target_list_s,
                       db->CreateListSchema(target_item_s));
  DataItem src_node_s = AllocateSchema();
  DataItem target_node_s = AllocateSchema();
  SetSchemaTriples(
      *db,
      {{src_node_s, {{"items", src_list_s}, {"next", src_node_s}}},
       {target_node_s, {{"items", target_list_s}, {"next", target_node_s}}}});

  // Use a 3-node chain so BFS visits in deterministic order:
  // depth 1: {1, 0} -> all new, non-ascending order (exercises fast path);
  // depth 2: {0, 1, 2, 3} -> partial overlap (reslices via GetSchemas);
  // depth 3: {0, 1} -> all duplicate (early return).
  DataSliceImpl lists =
      Slice({DataItem(AllocateSingleList()), DataItem(AllocateSingleList()),
             DataItem(AllocateSingleList())});
  ASSERT_OK(db->ExtendList(lists[0], Slice({objs[1], objs[0]})));
  ASSERT_OK(db->ExtendList(lists[1], objs));
  ASSERT_OK(db->ExtendList(lists[2], Slice({objs[0], objs[1]})));

  DataSliceImpl nodes = DataSliceImpl::AllocateEmptyObjects(3);
  SetDataTriples(*db, {{nodes[0], {{"items", lists[0]}, {"next", nodes[1]}}},
                       {nodes[1], {{"items", lists[1]}, {"next", nodes[2]}}},
                       {nodes[2], {{"items", lists[2]}}}});

  ASSERT_OK_AND_ASSIGN(auto res, Cast(nodes[0], src_node_s, db, target_node_s));
  EXPECT_EQ(res.values, nodes[0]);
  EXPECT_THAT(res.db->GetAttr(objs, "x"),
              IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(2.5),
                                       DataItem(3.5), DataItem(4.0))));

  // Duplicate ObjectIds within a single big-alloc slice trigger GetSchemas
  // reslicing on first visit.
  ASSERT_OK_AND_ASSIGN(auto dup_res,
                       Cast(Slice({objs[2], objs[0], objs[2]}),
                            DataItem(schema::kObject), db, target_item_s));
  EXPECT_THAT(
      dup_res.db->GetAttr(dup_res.values, "x"),
      IsOkAndHolds(ElementsAre(DataItem(3.5), DataItem(1.0), DataItem(3.5))));
}

TEST_P(DeepCastDbTest, DisallowedRemovingOrAddingAttrsFailsDeterministically) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem obj(AllocateSingleObject());
  DataItem src_schema = AllocateSchema();
  DataItem target_schema = AllocateSchema();

  SetSchemaTriples(
      *db,
      {{src_schema,
        {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
       {target_schema,
        {{"x", DataItem(schema::kFloat32)},
         {"z", DataItem(schema::kFloat32)},
         {"a", DataItem(schema::kFloat32)}}}});
  SetDataTriples(*db, {{obj, {{"x", DataItem(1)}, {"y", DataItem(2)}}}});

  EXPECT_THAT(Cast(obj, src_schema, db, target_schema,
                   {.allow_removing_attrs = false, .allow_new_attrs = true}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("attribute 'y' is missing in target schema")));
  // Reports the lexicographically smallest missing attribute ('a', not 'z').
  EXPECT_THAT(Cast(obj, src_schema, db, target_schema,
                   {.allow_removing_attrs = true, .allow_new_attrs = false}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("attribute 'a' is missing in source schema")));
}

TEST_P(DeepCastDbTest, ListsAndDictsAndCycles) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_node_s = AllocateSchema();
  DataItem target_node_s = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(DataItem src_list_s,
                       db->CreateListSchema(DataItem(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(DataItem target_list_s,
                       db->CreateListSchema(DataItem(schema::kFloat64)));
  ASSERT_OK_AND_ASSIGN(
      DataItem src_dict_s,
      db->CreateDictSchema(DataItem(schema::kInt32), src_list_s));
  ASSERT_OK_AND_ASSIGN(
      DataItem target_dict_s,
      db->CreateDictSchema(DataItem(schema::kInt64), target_list_s));

  SetSchemaTriples(
      *db, {{src_node_s, {{"self", src_node_s}, {"d", src_dict_s}}},
            {target_node_s, {{"self", target_node_s}, {"d", target_dict_s}}}});

  DataItem node(AllocateSingleObject());
  DataItem lst(AllocateSingleList());
  DataItem dct(AllocateSingleDict());
  ASSERT_OK(db->ExtendList(lst, CreateSlice<int32_t>({1, 2})));
  ASSERT_OK(db->SetInDict(dct, DataItem(7), lst));
  SetDataTriples(*db, {{node, {{"self", node}, {"d", dct}}}});

  int compat_calls = 0;
  auto counting_compat = [&](const DataItem& from, const DataItem& to) {
    ++compat_calls;
    return TestCompatible(from, to);
  };

  ASSERT_OK_AND_ASSIGN(
      auto res, Cast(node, src_node_s, db, target_node_s, {}, counting_compat));
  EXPECT_EQ(res.values, node);
  EXPECT_THAT(res.db->GetAttr(res.values, "self"), IsOkAndHolds(node));
  EXPECT_THAT(res.db->GetFromDict(dct, DataItem(int64_t{7})),
              IsOkAndHolds(lst));
  EXPECT_THAT(res.db->ExplodeList(lst, DataBagImpl::ListRange()),
              IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(2.0))));
  EXPECT_THAT(res.db->GetAttr(lst, schema::kSchemaAttr),
              IsOkAndHolds(DataItem()));
  // Root (1) + node.self (1) + node.d (1) + dict keys (1) + dict values (1) +
  // list items (1) = 6 checks. Revisit of `node` via `self` must not re-queue
  // `(src_node_s, target_node_s)` for redundant schema traversal.
  EXPECT_EQ(compat_calls, 6);

  // Missing `self` on an already-visited `(src_node_s, target_node_s)` pair
  // must also avoid re-enqueuing schema-only traversal.
  DataItem node_missing_self(AllocateSingleObject());
  SetDataTriples(*db, {{node_missing_self, {{"d", dct}}}});
  compat_calls = 0;
  ASSERT_OK(Cast(node_missing_self, src_node_s, db, target_node_s, {},
                 counting_compat));
  EXPECT_EQ(compat_calls, 6);

  // OBJECT slices holding lists and dicts cast to container schemas, and
  // container/entity kind mismatch is rejected.
  ASSERT_OK(db->SetAttr(lst, schema::kSchemaAttr, src_list_s));
  ASSERT_OK(db->SetAttr(dct, schema::kSchemaAttr, src_dict_s));
  ASSERT_OK_AND_ASSIGN(auto list_res,
                       Cast(lst, DataItem(schema::kObject), db, target_list_s));
  EXPECT_THAT(
      list_res.db->ExplodeList(list_res.values, DataBagImpl::ListRange()),
      IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(2.0))));
  EXPECT_THAT(list_res.db->GetAttr(list_res.values, schema::kSchemaAttr),
              IsOkAndHolds(DataItem()));
  ASSERT_OK_AND_ASSIGN(auto dict_res,
                       Cast(dct, DataItem(schema::kObject), db, target_dict_s));
  EXPECT_THAT(dict_res.db->GetFromDict(dict_res.values, DataItem(int64_t{7})),
              IsOkAndHolds(lst));
  EXPECT_THAT(dict_res.db->ExplodeList(lst, DataBagImpl::ListRange()),
              IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(2.0))));
  EXPECT_THAT(Cast(lst, DataItem(schema::kObject), db, target_node_s),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast list schema")));
}

TEST_P(DeepCastDbTest, ListEdgeCasesUnsetEmptyMixedAndDuplicates) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(DataItem src_list_s,
                       db->CreateListSchema(DataItem(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(DataItem target_list_ok,
                       db->CreateListSchema(DataItem(schema::kFloat64)));
  ASSERT_OK_AND_ASSIGN(DataItem target_list_bad,
                       db->CreateListSchema(DataItem(schema::kMask)));

  DataItem unset_list(AllocateSingleList());
  DataItem empty_list(AllocateSingleList());
  DataItem non_empty_list(AllocateSingleList());
  ASSERT_OK(
      db->ExtendList(empty_list, DataSliceImpl::CreateEmptyAndUnknownType(0)));
  ASSERT_OK(db->ExtendList(non_empty_list, CreateSlice<int32_t>({1, 2})));

  // Unset list validates item schema.
  EXPECT_OK(Cast(unset_list, src_list_s, db, target_list_ok));
  EXPECT_THAT(Cast(unset_list, src_list_s, db, target_list_bad),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema INT32 to MASK")));

  // Mixed set/unset/empty lists preserve presence and empty list [].
  ASSERT_OK_AND_ASSIGN(auto mixed_res,
                       Cast(Slice({non_empty_list, unset_list, empty_list}),
                            src_list_s, db, target_list_ok));
  EXPECT_THAT(mixed_res.db->GetListSize(mixed_res.values, /*fallbacks=*/{},
                                        /*return_zero_for_unset=*/false),
              IsOkAndHolds(ElementsAre(int64_t{2}, std::nullopt, int64_t{0})));
  EXPECT_THAT(
      mixed_res.db->ExplodeList(non_empty_list, DataBagImpl::ListRange()),
      IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(2.0))));

  // Duplicate list ObjectIds must not double list items.
  ASSERT_OK_AND_ASSIGN(auto dup_res,
                       Cast(Slice({non_empty_list, non_empty_list}), src_list_s,
                            db, target_list_ok));
  EXPECT_THAT(dup_res.db->ExplodeList(non_empty_list, DataBagImpl::ListRange()),
              IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(2.0))));
}

constexpr DeepCastParams kAllowDict{.allow_dict_as_entity = true};

TEST_P(DeepCastDbTest, DictAsEntityNestedCyclesAndConflicts) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem schema_a = AllocateSchema();
  DataItem schema_b = AllocateSchema();
  DataItem root_target = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(DataItem obj_dict_s,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kObject)));
  ASSERT_OK_AND_ASSIGN(DataItem str_int_dict_s,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(DataItem str_str_dict_s,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kString)));
  SetSchemaTriples(*db, {{schema_a, {{"x", DataItem(schema::kInt64)}}},
                         {schema_b, {{"x", DataItem(schema::kFloat64)}}},
                         {root_target,
                          {{"a", schema_a},
                           {"a_dup", schema_a},
                           {"as_dict", str_str_dict_s},
                           {"self", root_target}}}});

  DataItem inner_dict(AllocateSingleDict());
  DataItem kept_dict(AllocateSingleDict());
  DataItem outer_dict(AllocateSingleDict());
  ASSERT_OK(db->SetAttr(inner_dict, schema::kSchemaAttr, obj_dict_s));
  ASSERT_OK(db->SetAttr(kept_dict, schema::kSchemaAttr, obj_dict_s));
  ASSERT_OK(db->SetAttr(outer_dict, schema::kSchemaAttr, obj_dict_s));
  ASSERT_OK(db->SetInDict(inner_dict, TextItem("x"), DataItem(5)));
  ASSERT_OK(db->SetInDict(inner_dict, TextItem("ignored"), TextItem("skip")));
  ASSERT_OK(db->SetInDict(kept_dict, TextItem("x"), DataItem(7)));
  ASSERT_OK(db->SetInDict(outer_dict, TextItem("a"), inner_dict));
  ASSERT_OK(db->SetInDict(outer_dict, TextItem("a_dup"), inner_dict));
  ASSERT_OK(db->SetInDict(outer_dict, TextItem("as_dict"), kept_dict));
  ASSERT_OK(db->SetInDict(outer_dict, TextItem("self"), outer_dict));

  ASSERT_OK_AND_ASSIGN(
      auto res, Cast(outer_dict, obj_dict_s, db, root_target, kAllowDict));
  EXPECT_THAT(res.values, IsEntityUuid());
  ASSERT_OK_AND_ASSIGN(DataItem res_a, res.db->GetAttr(res.values, "a"));
  EXPECT_THAT(res_a, IsEntityUuid());
  EXPECT_THAT(res.db->GetAttr(res.values, "a_dup"), IsOkAndHolds(res_a));
  EXPECT_THAT(res.db->GetAttr(res.values, "as_dict"), IsOkAndHolds(kept_dict));
  EXPECT_THAT(res.db->GetAttr(res.values, "self"), IsOkAndHolds(res.values));
  EXPECT_THAT(res.db->GetAttr(res_a, "x"), IsOkAndHolds(DataItem(int64_t{5})));
  EXPECT_THAT(res.db->GetAttr(res_a, "ignored"), IsOkAndHolds(DataItem()));
  EXPECT_THAT(res.db->GetFromDict(kept_dict, TextItem("x")),
              IsOkAndHolds(TextItem("7")));

  // Repeated casts produce the same deterministic entity UUIDs.
  ASSERT_OK_AND_ASSIGN(
      auto res2, Cast(outer_dict, obj_dict_s, db, root_target, kAllowDict));
  EXPECT_EQ(res2.values, res.values);
  EXPECT_THAT(res2.db->GetAttr(res2.values, "a"), IsOkAndHolds(res_a));

  // Casting the same dict to two different target schemas (entity+entity or
  // entity+dict) is rejected just like entities.
  DataItem conflict_target = AllocateSchema();
  SetSchemaTriples(*db,
                   {{conflict_target, {{"a", schema_a}, {"b", schema_b}}}});
  DataItem conflict_dict(AllocateSingleDict());
  ASSERT_OK(db->SetInDict(conflict_dict, TextItem("a"), inner_dict));
  ASSERT_OK(db->SetInDict(conflict_dict, TextItem("b"), inner_dict));
  EXPECT_THAT(
      Cast(conflict_dict, obj_dict_s, db, conflict_target, kAllowDict),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("same object cannot be cast to multiple different")));

  DataItem entity_and_dict_target = AllocateSchema();
  SetSchemaTriples(*db, {{entity_and_dict_target,
                          {{"a", schema_a}, {"b", str_str_dict_s}}}});
  EXPECT_THAT(
      Cast(conflict_dict, obj_dict_s, db, entity_and_dict_target, kAllowDict),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("same object cannot be cast to multiple different")));

  // Conflicting source schemas on a dict cast as an entity are rejected.
  DataItem src_conflict_root = AllocateSchema();
  DataItem src_conflict_target = AllocateSchema();
  SetSchemaTriples(
      *db, {{src_conflict_root, {{"a", obj_dict_s}, {"b", str_int_dict_s}}},
            {src_conflict_target, {{"a", schema_a}, {"b", schema_a}}}});
  DataItem src_conflict_obj(AllocateSingleObject());
  SetDataTriples(*db,
                 {{src_conflict_obj, {{"a", inner_dict}, {"b", inner_dict}}}});
  EXPECT_THAT(Cast(src_conflict_obj, src_conflict_root, db, src_conflict_target,
                   kAllowDict),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("multiple schemas found")));
}

TEST_P(DeepCastDbTest, DictAsEntitySlicesAndObjectGroups) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem ent_s = AllocateSchema();
  DataItem target_s = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(DataItem dict_s,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(DataItem dict_s2,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kInt64)));
  SetSchemaTriples(*db, {{ent_s, {{"x", DataItem(schema::kInt32)}}},
                         {target_s, {{"x", DataItem(schema::kFloat64)}}}});

  DataItem d1(AllocateSingleDict());
  DataItem d2(AllocateSingleDict());
  DataItem d3(AllocateSingleDict());
  DataItem e1(AllocateSingleObject());
  ASSERT_OK_AND_ASSIGN((auto [big_objs, big_schemas]),
                       AllocateObjectsWithImplicitSchemas(*db, 4));
  SetSchemaTriples(*db, {{big_schemas[0], {{"x", DataItem(schema::kInt32)}}},
                         {big_schemas[1], {{"x", DataItem(schema::kInt64)}}},
                         {big_schemas[2], {{"x", DataItem(schema::kInt32)}}},
                         {big_schemas[3], {{"x", DataItem(schema::kInt64)}}}});
  SetDataTriples(*db, {{d1, {{schema::kSchemaAttr, dict_s}}},
                       {d2, {{schema::kSchemaAttr, dict_s2}}},
                       {d3, {{schema::kSchemaAttr, dict_s}}},
                       {e1, {{schema::kSchemaAttr, ent_s}, {"x", DataItem(4)}}},
                       {big_objs[0], {{"x", DataItem(6)}}},
                       {big_objs[1], {{"x", DataItem(int64_t{7})}}},
                       {big_objs[2], {{"x", DataItem(14)}}},
                       {big_objs[3], {{"x", DataItem(int64_t{15})}}}});
  ASSERT_OK(db->SetInDict(d1, TextItem("x"), DataItem(3)));
  ASSERT_OK(db->SetInDict(d2, TextItem("x"), DataItem(int64_t{8})));
  ASSERT_OK(db->SetInDict(d3, TextItem("x"), DataItem(9)));

  // Mixed OBJECT slice: dicts (including duplicates and multiple dict schemas)
  // remap to entity UUIDs, while uniform entities and kBigAlloc implicit-schema
  // entities preserve ObjectIds and attributes.
  DataSliceImpl mixed =
      Slice({d1, e1, big_objs[0], big_objs[1], DataItem(), d1, d2});
  ASSERT_OK_AND_ASSIGN(auto res, Cast(mixed, DataItem(schema::kObject), db,
                                      target_s, kAllowDict));
  EXPECT_TRUE(res.values.ContainsOnlyEntities());
  EXPECT_THAT(res.values,
              ElementsAre(IsEntityUuid(), e1, big_objs[0], big_objs[1],
                          DataItem(), res.values[0], IsEntityUuid()));
  EXPECT_NE(res.values[6], res.values[0]);
  EXPECT_THAT(res.db->GetAttr(res.values, "x"),
              IsOkAndHolds(ElementsAre(DataItem(3.0), DataItem(4.0),
                                       DataItem(6.0), DataItem(7.0), DataItem(),
                                       DataItem(3.0), DataItem(8.0))));
  EXPECT_THAT(res.db->GetAttr(res.values, schema::kSchemaAttr),
              IsOkAndHolds(Each(DataItem())));

  // Mixed OBJECT slice with big-allocation dicts and big-allocation entities
  // prunes replaced dict allocation IDs.
  DataSliceImpl big_dicts =
      DataSliceImpl::ObjectsFromAllocation(AllocateDicts(4), 4);
  ASSERT_OK(db->SetAttr(big_dicts, schema::kSchemaAttr,
                        DataSliceImpl::Create(4, dict_s)));
  ASSERT_OK(db->SetInDict(big_dicts, DataSliceImpl::Create(4, TextItem("x")),
                          CreateSlice<int32_t>({10, 11, 12, 13})));
  DataSliceImpl big_mixed =
      Slice({big_dicts[0], big_dicts[1], big_dicts[2], big_dicts[3],
             big_objs[0], big_objs[1], big_objs[2], big_objs[3]});
  ASSERT_OK_AND_ASSIGN(auto big_res, Cast(big_mixed, DataItem(schema::kObject),
                                          db, target_s, kAllowDict));
  EXPECT_TRUE(big_res.values.ContainsOnlyEntities());
  EXPECT_THAT(big_res.values,
              ElementsAre(IsEntityUuid(), IsEntityUuid(), IsEntityUuid(),
                          IsEntityUuid(), big_objs[0], big_objs[1], big_objs[2],
                          big_objs[3]));
  EXPECT_THAT(
      big_res.db->GetAttr(big_res.values, "x"),
      IsOkAndHolds(ElementsAre(DataItem(10.0), DataItem(11.0), DataItem(12.0),
                               DataItem(13.0), DataItem(6.0), DataItem(7.0),
                               DataItem(14.0), DataItem(15.0))));

  // Direct entity-schema cast with allow_dict_as_entity preserves ObjectIds.
  ASSERT_OK_AND_ASSIGN(auto direct_res,
                       Cast(e1, ent_s, db, target_s, kAllowDict));
  EXPECT_EQ(direct_res.values, e1);
  EXPECT_THAT(direct_res.db->GetAttr(direct_res.values, "x"),
              IsOkAndHolds(DataItem(4.0)));

  // Sparse all-dict slice under both struct dict schema and OBJECT schema.
  DataItem expected_d3_uuid;
  for (const DataItem& src_s : {dict_s, DataItem(schema::kObject)}) {
    ASSERT_OK_AND_ASSIGN(
        auto sparse_res,
        Cast(Slice({d1, DataItem(), d3}), src_s, db, target_s, kAllowDict));
    EXPECT_TRUE(sparse_res.values.ContainsOnlyEntities());
    EXPECT_THAT(sparse_res.values,
                ElementsAre(res.values[0], DataItem(), IsEntityUuid()));
    if (expected_d3_uuid.has_value()) {
      EXPECT_EQ(sparse_res.values[2], expected_d3_uuid);
    } else {
      expected_d3_uuid = sparse_res.values[2];
    }
    EXPECT_THAT(
        sparse_res.db->GetAttr(sparse_res.values, "x"),
        IsOkAndHolds(ElementsAre(DataItem(3.0), DataItem(), DataItem(9.0))));
  }
}

TEST_P(DeepCastDbTest, DictAsEntityValidationAndEdgeCases) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(DataItem str_int_dict_s,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(
      DataItem str_mask_dict_s,
      db->CreateDictSchema(DataItem(schema::kString), DataItem(schema::kMask)));
  DataItem target_entity_s = AllocateSchema();
  DataItem empty_entity_s = AllocateSchema();
  SetSchemaTriples(*db,
                   {{target_entity_s, {{"x", DataItem(schema::kFloat64)}}}});

  DataItem empty_dict(AllocateSingleDict());
  ASSERT_OK_AND_ASSIGN(auto empty_res, Cast(empty_dict, str_int_dict_s, db,
                                            target_entity_s, kAllowDict));
  EXPECT_THAT(empty_res.values, IsEntityUuid());
  EXPECT_THAT(empty_res.db->GetAttr(empty_res.values, "x"),
              IsOkAndHolds(DataItem()));

  // Empty target entity schema remaps dicts to entity UUIDs without reading
  // attributes.
  ASSERT_OK_AND_ASSIGN(
      auto empty_target_res,
      Cast(empty_dict, str_int_dict_s, db, empty_entity_s, kAllowDict));
  EXPECT_THAT(empty_target_res.values, IsEntityUuid());

  // Disabled allow_dict_as_entity rejects dict -> entity.
  EXPECT_THAT(Cast(empty_dict, str_int_dict_s, db, target_entity_s,
                   {.allow_dict_as_entity = false}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast dict schema")));

  // Empty/all-missing dict slice validates value schemas statically.
  ASSERT_OK_AND_ASSIGN(auto empty_slice_res,
                       Cast(DataSliceImpl::CreateEmptyAndUnknownType(2),
                            str_int_dict_s, db, target_entity_s, kAllowDict));
  EXPECT_EQ(empty_slice_res.values.present_count(), 0);
  EXPECT_THAT(empty_slice_res.db->GetSchemaAttr(target_entity_s, "x"),
              IsOkAndHolds(DataItem(schema::kFloat64)));
  EXPECT_THAT(Cast(DataSliceImpl::CreateEmptyAndUnknownType(2), str_mask_dict_s,
                   db, target_entity_s, kAllowDict),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema MASK to FLOAT64")));
}

TEST_P(DeepCastDbTest, EmptyDictSliceAndEmptyDicts) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(DataItem src_dict_s,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(DataItem target_dict_s,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kFloat64)));
  ASSERT_OK_AND_ASSIGN(DataItem bad_key_dict_s,
                       db->CreateDictSchema(DataItem(schema::kBytes),
                                            DataItem(schema::kFloat64)));
  ASSERT_OK_AND_ASSIGN(
      DataItem bad_val_dict_s,
      db->CreateDictSchema(DataItem(schema::kString), DataItem(schema::kMask)));

  // Empty dict slice validates schema pair cleanly without reading entries.
  ASSERT_OK_AND_ASSIGN(auto empty_slice_res,
                       Cast(DataSliceImpl::CreateEmptyAndUnknownType(2),
                            src_dict_s, db, target_dict_s));
  EXPECT_EQ(empty_slice_res.values.present_count(), 0);
  EXPECT_THAT(empty_slice_res.db->GetSchemaAttr(target_dict_s,
                                                schema::kDictValuesSchemaAttr),
              IsOkAndHolds(DataItem(schema::kFloat64)));

  // Non-empty slice containing an empty dict {} casts to both dict and OBJECT,
  // and still validates incompatible key/value schemas.
  DataItem empty_dict(AllocateSingleDict());
  ASSERT_OK_AND_ASSIGN(auto empty_dict_res,
                       Cast(empty_dict, src_dict_s, db, target_dict_s));
  EXPECT_EQ(empty_dict_res.values, empty_dict);
  ASSERT_OK_AND_ASSIGN(auto keys_and_edge,
                       empty_dict_res.db->GetDictKeys(empty_dict_res.values));
  EXPECT_EQ(keys_and_edge.first.size(), 0);

  ASSERT_OK_AND_ASSIGN(auto empty_dict_obj_res,
                       CastToObject(empty_dict, src_dict_s, db));
  EXPECT_EQ(empty_dict_obj_res.values, empty_dict);
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(SetObjectDictSchema(*expected_db, empty_dict));
    EXPECT_THAT(empty_dict_obj_res.db, DataBagEqual(expected_db));
  }

  EXPECT_THAT(Cast(empty_dict, src_dict_s, db, bad_key_dict_s),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema STRING to BYTES")));
  EXPECT_THAT(Cast(empty_dict, src_dict_s, db, bad_val_dict_s),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema INT32 to MASK")));
}

TEST_P(DeepCastDbTest, RecursiveObjectCastingRootAndNested) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem inner_s = AllocateSchema();
  DataItem outer_s = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(DataItem list_s, db->CreateListSchema(inner_s));
  ASSERT_OK_AND_ASSIGN(
      DataItem dict_s,
      db->CreateDictSchema(DataItem(schema::kString), inner_s));

  SetSchemaTriples(
      *db, {{inner_s, {{"v", DataItem(schema::kInt32)}}},
            {outer_s, {{"inner", inner_s}, {"lst", list_s}, {"dct", dict_s}}}});

  DataItem inner(AllocateSingleObject());
  DataItem lst(AllocateSingleList());
  DataItem dct(AllocateSingleDict());
  DataItem outer(AllocateSingleObject());

  ASSERT_OK(db->ExtendList(lst, DataSliceImpl::Create(1, inner)));
  ASSERT_OK(db->SetInDict(dct, TextItem("k"), inner));
  SetDataTriples(*db,
                 {{inner, {{"v", DataItem(42)}}},
                  {outer, {{"inner", inner}, {"lst", lst}, {"dct", dct}}}});

  auto make_expected_db = [&]() -> absl::StatusOr<DataBagImplPtr> {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    RETURN_IF_ERROR(SetObjectEntitySchema(*expected_db, inner, {"v"}));
    RETURN_IF_ERROR(SetObjectListSchema(*expected_db, lst));
    RETURN_IF_ERROR(SetObjectDictSchema(*expected_db, dct));
    RETURN_IF_ERROR(
        expected_db->ExtendList(lst, DataSliceImpl::Create(1, inner)));
    RETURN_IF_ERROR(expected_db->SetInDict(dct, TextItem("k"), inner));
    SetDataTriples(*expected_db,
                   {{outer, {{"inner", inner}, {"lst", lst}, {"dct", dct}}},
                    {inner, {{"v", DataItem(42)}}}});
    return expected_db;
  };

  // Root OBJECT cast embeds implicit schemas on entities, LIST[OBJECT] on
  // lists, and DICT{OBJECT, OBJECT} on dicts recursively.
  ASSERT_OK_AND_ASSIGN(auto res, CastToObject(outer, outer_s, db));
  EXPECT_EQ(res.values, outer);
  {
    ASSERT_OK_AND_ASSIGN(DataBagImplPtr expected_db, make_expected_db());
    ASSERT_OK(
        SetObjectEntitySchema(*expected_db, outer, {"inner", "lst", "dct"}));
    EXPECT_THAT(res.db, DataBagEqual(expected_db));
  }

  // Nested OBJECT target inside a struct target keeps root typed (no
  // __schema__ on `outer`) while recursively embedding OBJECT schemas on
  // nested fields.
  DataItem target_outer_s = AllocateSchema();
  SetSchemaTriples(*db, {{target_outer_s,
                          {{"inner", DataItem(schema::kObject)},
                           {"lst", DataItem(schema::kObject)},
                           {"dct", DataItem(schema::kObject)}}}});
  ASSERT_OK_AND_ASSIGN(auto nested_res,
                       Cast(outer, outer_s, db, target_outer_s));
  EXPECT_EQ(nested_res.values, outer);
  {
    ASSERT_OK_AND_ASSIGN(DataBagImplPtr expected_db, make_expected_db());
    SetSchemaTriples(*expected_db, {{target_outer_s,
                                     {{"inner", DataItem(schema::kObject)},
                                      {"lst", DataItem(schema::kObject)},
                                      {"dct", DataItem(schema::kObject)}}}});
    EXPECT_THAT(nested_res.db, DataBagEqual(expected_db));
  }
}

TEST_P(DeepCastDbTest, RecursiveObjectCastingEdgeCases) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();

  // 1. Zero-attribute uniform entity and zero-attribute big-alloc entities
  // still receive embedded implicit schemas.
  DataItem empty_ent_s = AllocateSchema();
  DataItem empty_ent(AllocateSingleObject());
  ASSERT_OK_AND_ASSIGN(auto empty_ent_res,
                       CastToObject(empty_ent, empty_ent_s, db));
  EXPECT_EQ(empty_ent_res.values, empty_ent);
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(SetObjectEntitySchema(*expected_db, empty_ent));
    EXPECT_THAT(empty_ent_res.db, DataBagEqual(expected_db));
  }

  ASSERT_OK_AND_ASSIGN((auto [big_empty_objs, big_empty_schemas]),
                       AllocateObjectsWithImplicitSchemas(*db, 4));
  ASSERT_OK_AND_ASSIGN(
      auto big_empty_res,
      CastToObject(big_empty_objs, DataItem(schema::kObject), db));
  EXPECT_THAT(big_empty_res.values, IsEquivalentTo(big_empty_objs));
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(expected_db->SetAttr(big_empty_objs, schema::kSchemaAttr,
                                   big_empty_schemas));
    EXPECT_THAT(big_empty_res.db, DataBagEqual(expected_db));
  }

  // 2. Unset list cast to OBJECT embeds LIST[OBJECT].
  ASSERT_OK_AND_ASSIGN(DataItem int_list_s,
                       db->CreateListSchema(DataItem(schema::kInt32)));
  DataItem unset_lst(AllocateSingleList());
  ASSERT_OK_AND_ASSIGN(auto unset_lst_res,
                       CastToObject(unset_lst, int_list_s, db));
  EXPECT_EQ(unset_lst_res.values, unset_lst);
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(SetObjectListSchema(*expected_db, unset_lst));
    EXPECT_THAT(unset_lst_res.db, DataBagEqual(expected_db));
  }

  // 3. Primitive-only OBJECT slice and mixed primitive + DType + ObjectId
  // OBJECT slice cast to OBJECT.
  DataSliceImpl prim_only = Slice({DataItem(1), TextItem("hi"), DataItem()});
  ASSERT_OK_AND_ASSIGN(auto prim_res,
                       CastToObject(prim_only, DataItem(schema::kObject), db));
  EXPECT_THAT(prim_res.values,
              ElementsAre(DataItem(1), TextItem("hi"), DataItem()));
  EXPECT_THAT(prim_res.db, DataBagEqual(DataBagImpl::CreateEmptyDatabag()));

  DataItem ent_s = AllocateSchema();
  SetSchemaTriples(*db, {{ent_s, {{"x", DataItem(schema::kInt32)}}}});
  DataItem obj(AllocateSingleObject());
  SetDataTriples(*db,
                 {{obj, {{schema::kSchemaAttr, ent_s}, {"x", DataItem(7)}}}});
  DataItem mixed_lst(AllocateSingleList());
  ASSERT_OK(db->ExtendList(mixed_lst, CreateSlice<int32_t>({11, 12})));
  ASSERT_OK(db->SetAttr(mixed_lst, schema::kSchemaAttr, int_list_s));
  ASSERT_OK_AND_ASSIGN(DataItem str_int_dict_s,
                       db->CreateDictSchema(DataItem(schema::kString),
                                            DataItem(schema::kInt32)));
  DataItem mixed_dct(AllocateSingleDict());
  ASSERT_OK(db->SetInDict(mixed_dct, TextItem("k"), DataItem(99)));
  ASSERT_OK(db->SetAttr(mixed_dct, schema::kSchemaAttr, str_int_dict_s));

  DataSliceImpl mixed = Slice({DataItem(1), DataItem(schema::kInt32), obj,
                               mixed_lst, mixed_dct, DataItem()});
  ASSERT_OK_AND_ASSIGN(auto mixed_res,
                       CastToObject(mixed, DataItem(schema::kObject), db));
  EXPECT_THAT(mixed_res.values,
              ElementsAre(DataItem(1), DataItem(schema::kInt32), obj, mixed_lst,
                          mixed_dct, DataItem()));
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(SetObjectEntitySchema(*expected_db, obj, {"x"}));
    ASSERT_OK(SetObjectListSchema(*expected_db, mixed_lst));
    ASSERT_OK(SetObjectDictSchema(*expected_db, mixed_dct));
    ASSERT_OK(
        expected_db->ExtendList(mixed_lst, CreateSlice<int32_t>({11, 12})));
    ASSERT_OK(expected_db->SetInDict(mixed_dct, TextItem("k"), DataItem(99)));
    SetDataTriples(*expected_db, {{obj, {{"x", DataItem(7)}}}});
    EXPECT_THAT(mixed_res.db, DataBagEqual(expected_db));
  }

  // 4. Cyclic entity/list/dict graph cast to OBJECT terminates and embeds
  // schemas.
  DataItem node_s = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(DataItem node_list_s, db->CreateListSchema(node_s));
  ASSERT_OK_AND_ASSIGN(DataItem node_dict_s,
                       db->CreateDictSchema(DataItem(schema::kString), node_s));
  SetSchemaTriples(
      *db, {{node_s,
             {{"self", node_s}, {"lst", node_list_s}, {"dct", node_dict_s}}}});
  DataItem node(AllocateSingleObject());
  DataItem cyc_lst(AllocateSingleList());
  DataItem cyc_dct(AllocateSingleDict());
  ASSERT_OK(db->ExtendList(cyc_lst, DataSliceImpl::Create(1, node)));
  ASSERT_OK(db->SetInDict(cyc_dct, TextItem("k"), node));
  SetDataTriples(
      *db, {{node, {{"self", node}, {"lst", cyc_lst}, {"dct", cyc_dct}}}});
  ASSERT_OK_AND_ASSIGN(auto cyc_res, CastToObject(node, node_s, db));
  EXPECT_EQ(cyc_res.values, node);
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(
        SetObjectEntitySchema(*expected_db, node, {"self", "lst", "dct"}));
    ASSERT_OK(SetObjectListSchema(*expected_db, cyc_lst));
    ASSERT_OK(SetObjectDictSchema(*expected_db, cyc_dct));
    ASSERT_OK(expected_db->ExtendList(cyc_lst, DataSliceImpl::Create(1, node)));
    ASSERT_OK(expected_db->SetInDict(cyc_dct, TextItem("k"), node));
    SetDataTriples(
        *expected_db,
        {{node, {{"self", node}, {"lst", cyc_lst}, {"dct", cyc_dct}}}});
    EXPECT_THAT(cyc_res.db, DataBagEqual(expected_db));
  }

  // Empty cyclic schema cast to OBJECT terminates without writing data.
  ASSERT_OK_AND_ASSIGN(auto empty_cyc_res,
                       CastToObject(DataItem(), node_s, db));
  EXPECT_EQ(empty_cyc_res.values, DataItem());
  EXPECT_THAT(empty_cyc_res.db,
              DataBagEqual(DataBagImpl::CreateEmptyDatabag()));

  // 5. Dict with entity keys cast to OBJECT embeds schemas on both keys and
  // values.
  ASSERT_OK_AND_ASSIGN(DataItem ent_key_dict_s,
                       db->CreateDictSchema(ent_s, DataItem(schema::kInt32)));
  DataItem key_ent(AllocateSingleObject());
  SetDataTriples(*db, {{key_ent, {{"x", DataItem(5)}}}});
  DataItem ent_key_dct(AllocateSingleDict());
  ASSERT_OK(db->SetInDict(ent_key_dct, key_ent, DataItem(100)));
  ASSERT_OK_AND_ASSIGN(auto ent_key_res,
                       CastToObject(ent_key_dct, ent_key_dict_s, db));
  EXPECT_EQ(ent_key_res.values, ent_key_dct);
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(SetObjectDictSchema(*expected_db, ent_key_dct));
    ASSERT_OK(SetObjectEntitySchema(*expected_db, key_ent, {"x"}));
    ASSERT_OK(expected_db->SetInDict(ent_key_dct, key_ent, DataItem(100)));
    SetDataTriples(*expected_db, {{key_ent, {{"x", DataItem(5)}}}});
    EXPECT_THAT(ent_key_res.db, DataBagEqual(expected_db));
  }

  // 6. Entity attribute with missing value records `attr: OBJECT` without a
  // data triple, and partially missing struct slice preserves missing slots.
  DataItem missing_attr_ent(AllocateSingleObject());
  ASSERT_OK_AND_ASSIGN(
      auto sparse_ent_res,
      CastToObject(Slice({missing_attr_ent, DataItem()}), ent_s, db));
  EXPECT_THAT(sparse_ent_res.values, ElementsAre(missing_attr_ent, DataItem()));
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(SetObjectEntitySchema(*expected_db, missing_attr_ent, {"x"}));
    EXPECT_THAT(sparse_ent_res.db, DataBagEqual(expected_db));
  }

  // 7. Mixed DType + struct-schema ObjectId slice under SCHEMA is rejected.
  EXPECT_THAT(CastToObject(Slice({DataItem(schema::kInt32), ent_s}),
                           DataItem(schema::kSchema), db),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("only DType schemas can be converted to "
                                 "OBJECT")));
}

TEST_P(DeepCastDbTest, NestedObjectRejectsItemIdAndStructSchemaValues) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem target_s = AllocateSchema();
  SetSchemaTriples(*db, {{target_s, {{"v", DataItem(schema::kObject)}}}});

  DataItem src_itemid_s = AllocateSchema();
  SetSchemaTriples(*db, {{src_itemid_s, {{"v", DataItem(schema::kItemId)}}}});
  DataItem root1(AllocateSingleObject());
  SetDataTriples(*db, {{root1, {{"v", DataItem(AllocateSingleObject())}}}});

  EXPECT_THAT(Cast(root1, src_itemid_s, db, target_s),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema ITEMID to OBJECT")));

  DataItem src_schema_s = AllocateSchema();
  SetSchemaTriples(*db, {{src_schema_s, {{"v", DataItem(schema::kSchema)}}}});
  DataItem root2(AllocateSingleObject());
  SetDataTriples(*db, {{root2, {{"v", AllocateSchema()}}}});

  EXPECT_THAT(Cast(root2, src_schema_s, db, target_s),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot convert schema values")));
}

TEST_P(DeepCastDbTest, ConflictingTargetSchemaAndObjectReportsObjectName) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_inner = AllocateSchema();
  DataItem target_a = AllocateSchema();
  DataItem src_root = AllocateSchema();
  DataItem target_root = AllocateSchema();
  SetSchemaTriples(
      *db,
      {{src_inner, {{"x", DataItem(schema::kInt32)}}},
       {target_a, {{"x", DataItem(schema::kInt64)}}},
       {src_root, {{"a", src_inner}, {"b", src_inner}}},
       {target_root, {{"a", target_a}, {"b", DataItem(schema::kObject)}}}});
  DataItem shared(AllocateSingleObject());
  DataItem root(AllocateSingleObject());
  SetDataTriples(*db, {{shared, {{"x", DataItem(1)}}},
                       {root, {{"a", shared}, {"b", shared}}}});

  EXPECT_THAT(
      Cast(root, src_root, db, target_root),
      StatusIs(absl::StatusCode::kInvalidArgument,
               AllOf(HasSubstr("same object cannot be cast to multiple"),
                     HasSubstr("OBJECT"))));
}

TEST_P(DeepCastDbTest, ConflictingTargetSchemasOnSharedEntityRaises) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_inner = AllocateSchema();
  DataItem target_a = AllocateSchema();
  DataItem target_b = AllocateSchema();
  DataItem src_root = AllocateSchema();
  DataItem target_root = AllocateSchema();

  SetSchemaTriples(*db, {{src_inner, {{"x", DataItem(schema::kInt32)}}},
                         {target_a, {{"x", DataItem(schema::kInt64)}}},
                         {target_b, {{"x", DataItem(schema::kFloat64)}}},
                         {src_root, {{"a", src_inner}, {"b", src_inner}}},
                         {target_root, {{"a", target_a}, {"b", target_b}}}});

  DataItem shared(AllocateSingleObject());
  DataItem root(AllocateSingleObject());
  SetDataTriples(*db, {{shared, {{"x", DataItem(1)}}},
                       {root, {{"a", shared}, {"b", shared}}}});

  EXPECT_THAT(
      Cast(root, src_root, db, target_root),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("same object cannot be cast to multiple different")));
}

TEST_P(DeepCastDbTest, ConflictingSourceSchemasOnSharedEntityRaises) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_s1 = AllocateSchema();
  DataItem src_s2 = AllocateSchema();
  DataItem target_inner = AllocateSchema();
  DataItem src_root = AllocateSchema();
  DataItem target_root = AllocateSchema();
  SetSchemaTriples(*db,
                   {{src_s1, {{"x", DataItem(schema::kInt32)}}},
                    {src_s2, {{"x", DataItem(schema::kInt32)}}},
                    {target_inner, {{"x", DataItem(schema::kFloat64)}}},
                    {src_root, {{"a", src_s1}, {"b", src_s2}}},
                    {target_root, {{"a", target_inner}, {"b", target_inner}}}});
  DataItem shared(AllocateSingleObject());
  DataItem root(AllocateSingleObject());
  SetDataTriples(*db, {{shared, {{"x", DataItem(1)}}},
                       {root, {{"a", shared}, {"b", shared}}}});

  EXPECT_THAT(Cast(root, src_root, db, target_root),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("multiple schemas found")));

  // Also detects conflicting source schema when one path is a uniform OBJECT.
  DataItem src_obj_root = AllocateSchema();
  SetSchemaTriples(
      *db, {{src_obj_root, {{"a", src_s1}, {"b", DataItem(schema::kObject)}}}});
  ASSERT_OK(db->SetAttr(shared, schema::kSchemaAttr, src_s2));
  EXPECT_THAT(Cast(root, src_obj_root, db, target_root),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("multiple schemas found")));

  // Also detects conflicting source schema through the kBigAlloc OBJECT path.
  ASSERT_OK_AND_ASSIGN((auto [big_objs, big_schemas]),
                       AllocateObjectsWithImplicitSchemas(*db, 4));
  ASSERT_OK(db->SetSchemaAttr(big_schemas, "x", DataItem(schema::kInt32)));
  ASSERT_OK(db->SetAttr(big_objs, "x", CreateSlice<int32_t>({1, 2, 3, 4})));
  ASSERT_OK_AND_ASSIGN(DataItem obj_list_s,
                       db->CreateListSchema(DataItem(schema::kObject)));
  ASSERT_OK_AND_ASSIGN(DataItem target_list_s,
                       db->CreateListSchema(target_inner));
  DataItem big_src_root = AllocateSchema();
  DataItem big_target_root = AllocateSchema();
  SetSchemaTriples(
      *db,
      {{big_src_root, {{"lst", obj_list_s}, {"direct", src_s1}}},
       {big_target_root, {{"lst", target_list_s}, {"direct", target_inner}}}});
  DataItem lst(AllocateSingleList());
  ASSERT_OK(db->ExtendList(lst, big_objs));
  DataItem big_root(AllocateSingleObject());
  SetDataTriples(*db, {{big_root, {{"lst", lst}, {"direct", big_objs[1]}}}});
  EXPECT_THAT(Cast(big_root, big_src_root, db, big_target_root),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("multiple schemas found")));
}

TEST_P(DeepCastDbTest, BigAllocHeterogeneousImplicitSchemas) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN((auto [objs, implicit_schemas]),
                       AllocateObjectsWithImplicitSchemas(*db, 4));
  // implicit_schemas[2] intentionally lacks "a".
  SetSchemaTriples(
      *db,
      {{implicit_schemas[0],
        {{"a", DataItem(schema::kInt32)}, {"drop", DataItem(schema::kInt32)}}},
       {implicit_schemas[1], {{"a", DataItem(schema::kString)}}},
       {implicit_schemas[3], {{"a", DataItem(schema::kInt32)}}}});
  SetDataTriples(*db, {{objs[0], {{"a", DataItem(10)}, {"drop", DataItem(99)}}},
                       {objs[1], {{"a", DataItem(arolla::Text("hi"))}}},
                       {objs[3], {{"a", DataItem(7)}}}});

  DataItem target_str_s = AllocateSchema();
  SetSchemaTriples(*db, {{target_str_s, {{"a", DataItem(schema::kString)}}}});

  // Extra attribute on object 0 fails when allow_removing_attrs=false.
  EXPECT_THAT(Cast(objs, DataItem(schema::kObject), db, target_str_s,
                   {.allow_removing_attrs = false, .allow_new_attrs = true}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("attribute 'drop' is missing in target")));

  // Missing attribute on object 2 fails when allow_new_attrs=false.
  EXPECT_THAT(Cast(objs, DataItem(schema::kObject), db, target_str_s,
                   {.allow_removing_attrs = true, .allow_new_attrs = false}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("missing in some source schemas")));

  // Succeeds when both allow_removing_attrs and allow_new_attrs are true.
  ASSERT_OK_AND_ASSIGN(
      auto res, Cast(objs, DataItem(schema::kObject), db, target_str_s,
                     {.allow_removing_attrs = true, .allow_new_attrs = true}));
  EXPECT_THAT(res.db->GetAttr(res.values, "a"),
              IsOkAndHolds(ElementsAre(DataItem(arolla::Text("10")),
                                       DataItem(arolla::Text("hi")), DataItem(),
                                       DataItem(arolla::Text("7")))));
  EXPECT_THAT(res.db->GetAttr(res.values, "drop"),
              IsOkAndHolds(
                  ElementsAre(DataItem(), DataItem(), DataItem(), DataItem())));
  EXPECT_THAT(res.db->GetAttr(res.values, schema::kSchemaAttr),
              IsOkAndHolds(
                  ElementsAre(DataItem(), DataItem(), DataItem(), DataItem())));

  // Recursive OBJECT cast preserves per-object attribute schema presence.
  ASSERT_OK_AND_ASSIGN(auto obj_res,
                       CastToObject(objs, DataItem(schema::kObject), db));
  EXPECT_THAT(obj_res.values, IsEquivalentTo(objs));
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(SetObjectEntitySchema(*expected_db, objs[0], {"a", "drop"}));
    ASSERT_OK(SetObjectEntitySchema(*expected_db, objs[1], {"a"}));
    ASSERT_OK(SetObjectEntitySchema(*expected_db, objs[2]));
    ASSERT_OK(SetObjectEntitySchema(*expected_db, objs[3], {"a"}));
    SetDataTriples(*expected_db,
                   {{objs[0], {{"a", DataItem(10)}, {"drop", DataItem(99)}}},
                    {objs[1], {{"a", TextItem("hi")}}},
                    {objs[3], {{"a", DataItem(7)}}}});
    EXPECT_THAT(obj_res.db, DataBagEqual(expected_db));
  }

  // Per-object schema rejected by AreSchemasCompatible fails.
  DataItem forbidden = implicit_schemas[2];
  auto reject_one = [&](const DataItem& from, const DataItem& to) {
    return !(from == forbidden && to == target_str_s) &&
           TestCompatible(from, to);
  };
  EXPECT_THAT(
      Cast(objs, DataItem(schema::kObject), db, target_str_s,
           {.allow_removing_attrs = true, .allow_new_attrs = true}, reject_one),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("cannot cast schema")));

  // Incompatible per-object schema (MASK -> STRING) fails statically even if
  // that object's value is missing.
  ASSERT_OK(
      db->SetSchemaAttr(implicit_schemas[2], "a", DataItem(schema::kMask)));
  EXPECT_THAT(Cast(objs, DataItem(schema::kObject), db, target_str_s,
                   {.allow_removing_attrs = true}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema MASK to STRING")));
}

TEST_P(DeepCastDbTest, ObjectSliceNestedBigAllocAndMixedGroups) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();

  // Nested OBJECT attribute on kBigAlloc entities (re-entrant
  // ForEachObjectGroup from ForEachChildOfObjects) + mixed kUniform and
  // kBigAlloc groups in one OBJECT slice.
  ASSERT_OK_AND_ASSIGN((auto [inner_objs, inner_schemas]),
                       AllocateObjectsWithImplicitSchemas(*db, 4));
  SetSchemaTriples(*db,
                   {{inner_schemas[0], {{"v", DataItem(schema::kInt32)}}},
                    {inner_schemas[1], {{"v", DataItem(schema::kFloat32)}}},
                    {inner_schemas[2], {{"v", DataItem(schema::kInt32)}}},
                    {inner_schemas[3], {{"v", DataItem(schema::kFloat32)}}}});
  SetDataTriples(*db, {{inner_objs[0], {{"v", DataItem(1)}}},
                       {inner_objs[1], {{"v", DataItem(2.5f)}}},
                       {inner_objs[2], {{"v", DataItem(3)}}},
                       {inner_objs[3], {{"v", DataItem(4.5f)}}}});

  ASSERT_OK_AND_ASSIGN((auto [outer_objs, outer_schemas]),
                       AllocateObjectsWithImplicitSchemas(*db, 4));
  ASSERT_OK(
      db->SetSchemaAttr(outer_schemas, "child", DataItem(schema::kObject)));
  ASSERT_OK(db->SetAttr(outer_objs, "child", inner_objs));

  DataItem uniform_child_s = AllocateSchema();
  DataItem uniform_outer_s = AllocateSchema();
  SetSchemaTriples(*db, {{uniform_child_s, {{"v", DataItem(schema::kInt32)}}},
                         {uniform_outer_s, {{"child", uniform_child_s}}}});
  DataItem u_child(AllocateSingleObject());
  DataItem u_outer(AllocateSingleObject());
  SetDataTriples(
      *db, {{u_child, {{"v", DataItem(9)}}},
            {u_outer,
             {{schema::kSchemaAttr, uniform_outer_s}, {"child", u_child}}}});

  DataItem target_child_s = AllocateSchema();
  DataItem target_outer_s = AllocateSchema();
  SetSchemaTriples(*db, {{target_child_s, {{"v", DataItem(schema::kFloat64)}}},
                         {target_outer_s, {{"child", target_child_s}}}});

  DataSliceImpl mixed = Slice(
      {outer_objs[0], u_outer, outer_objs[1], outer_objs[2], outer_objs[3]});
  ASSERT_OK_AND_ASSIGN(auto mixed_res, Cast(mixed, DataItem(schema::kObject),
                                            db, target_outer_s));
  ASSERT_OK_AND_ASSIGN(DataSliceImpl res_children,
                       mixed_res.db->GetAttr(mixed_res.values, "child"));
  EXPECT_THAT(
      mixed_res.db->GetAttr(res_children, "v"),
      IsOkAndHolds(ElementsAre(DataItem(1.0), DataItem(9.0), DataItem(2.5),
                               DataItem(3.0), DataItem(4.5))));
}

TEST_P(DeepCastDbTest, BigAllocPrefixAndPartialOverlap) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  constexpr int kTotal = 4;
  constexpr int kHalf = 2;
  AllocationId alloc = Allocate(kTotal);
  DataSliceImpl all_objs = DataSliceImpl::ObjectsFromAllocation(alloc, kTotal);
  ASSERT_OK(db->SetAttr(all_objs, "x", CreateSlice<int32_t>({0, 1, 2, 3})));

  DataItem src_item_s = AllocateSchema();
  DataItem target_a_s = AllocateSchema();
  DataItem target_b_s = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(DataItem src_list_s, db->CreateListSchema(src_item_s));
  ASSERT_OK_AND_ASSIGN(DataItem target_list_a_s,
                       db->CreateListSchema(target_a_s));
  ASSERT_OK_AND_ASSIGN(DataItem target_list_b_s,
                       db->CreateListSchema(target_b_s));
  DataItem src_root_s = AllocateSchema();
  DataItem target_root_same_s = AllocateSchema();
  DataItem target_root_diff_s = AllocateSchema();
  SetSchemaTriples(
      *db, {{src_item_s, {{"x", DataItem(schema::kInt32)}}},
            {target_a_s, {{"x", DataItem(schema::kInt64)}}},
            {target_b_s, {{"x", DataItem(schema::kFloat64)}}},
            {src_root_s, {{"first", src_list_s}, {"second", src_list_s}}},
            {target_root_same_s,
             {{"first", target_list_a_s}, {"second", target_list_a_s}}},
            {target_root_diff_s,
             {{"first", target_list_a_s}, {"second", target_list_b_s}}}});

  DataSliceImpl prefix = all_objs.SubSlice(0, kHalf);
  DataSliceImpl tail = all_objs.SubSlice(kHalf, kTotal - kHalf);
  DataSliceImpl overlap_one = Slice({all_objs[1]});

  auto make_root = [&](const DataSliceImpl& first,
                       const DataSliceImpl& second) {
    DataItem l1(AllocateSingleList());
    DataItem l2(AllocateSingleList());
    EXPECT_OK(db->ExtendList(l1, first));
    EXPECT_OK(db->ExtendList(l2, second));
    DataItem root(AllocateSingleObject());
    SetDataTriples(*db, {{root, {{"first", l1}, {"second", l2}}}});
    return root;
  };

  // 1. Tail first, then prefix, with same target schema -> neither clobbers.
  ASSERT_OK_AND_ASSIGN(auto same_res, Cast(make_root(tail, prefix), src_root_s,
                                           db, target_root_same_s));
  EXPECT_THAT(
      same_res.db->GetAttr(all_objs, "x"),
      IsOkAndHolds(ElementsAre(DataItem(int64_t{0}), DataItem(int64_t{1}),
                               DataItem(int64_t{2}), DataItem(int64_t{3}))));

  // 2. Prefix first, then disjoint tail, with different target schemas -> ok.
  ASSERT_OK_AND_ASSIGN(auto diff_res, Cast(make_root(prefix, tail), src_root_s,
                                           db, target_root_diff_s));
  EXPECT_THAT(
      diff_res.db->GetAttr(all_objs, "x"),
      IsOkAndHolds(ElementsAre(DataItem(int64_t{0}), DataItem(int64_t{1}),
                               DataItem(2.0), DataItem(3.0))));

  // 3. Prefix then overlapping element with conflicting target schema -> error.
  EXPECT_THAT(
      Cast(make_root(prefix, overlap_one), src_root_s, db, target_root_diff_s),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("same object cannot be cast to multiple")));

  // 4. Overlapping element then prefix with conflicting target schema -> error.
  EXPECT_THAT(
      Cast(make_root(overlap_one, prefix), src_root_s, db, target_root_diff_s),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("same object cannot be cast to multiple")));
}

TEST_P(DeepCastDbTest, CustomCastingCallbacksAndModes) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem float_s = AllocateSchema();
  DataItem int_s = AllocateSchema();
  DataItem obj_field_s = AllocateSchema();
  SetSchemaTriples(*db, {{float_s, {{"x", DataItem(schema::kFloat32)}}},
                         {int_s, {{"x", DataItem(schema::kInt32)}}},
                         {obj_field_s, {{"x", DataItem(schema::kObject)}}}});
  DataItem e_float(AllocateSingleObject());
  DataItem e_obj(AllocateSingleObject());
  SetDataTriples(*db, {{e_float, {{"x", DataItem(1.5f)}}},
                       {e_obj, {{"x", DataItem(2.5f)}}}});

  // 1. Implicit-only schema callback rejects FLOAT32 -> INT32.
  auto implicit_only = [](const DataItem& from, const DataItem& to) {
    if (to.is_struct_schema()) {
      return from.is_struct_schema() || from == schema::kNone;
    }
    return schema::IsImplicitlyCastableTo(from, to);
  };
  EXPECT_THAT(Cast(e_float, float_s, db, int_s, {}, implicit_only),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema FLOAT32 to INT32")));

  // 1a. Callback disallowing OBJECT target rejects deep casting to OBJECT.
  auto no_object_target = [](const DataItem& from, const DataItem& to) {
    return to != schema::kObject && TestCompatible(from, to);
  };
  EXPECT_THAT(
      CastToObject(e_float, float_s, db, no_object_target),
      StatusIs(absl::StatusCode::kInvalidArgument, HasSubstr("to OBJECT")));

  // 1b. Callback rejecting a specific struct schema is honored when reached
  // through a uniform OBJECT slice.
  ASSERT_OK(db->SetAttr(e_float, schema::kSchemaAttr, float_s));
  auto reject_float_s = [&](const DataItem& from, const DataItem& to) {
    return from != float_s && TestCompatible(from, to);
  };
  EXPECT_THAT(
      Cast(e_float, DataItem(schema::kObject), db, int_s, {}, reject_float_s),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("cannot cast schema")));

  // 2. Custom cast_data_cb receives (values, src_schema, target_schema),
  // rejects float -> int even for values inside OBJECT, and preserves
  // non-InvalidArgument status codes verbatim.
  auto no_float_to_int =
      [](const DataSliceImpl& values, const DataItem& src_schema,
         const DataItem& target_schema) -> absl::StatusOr<DataSliceImpl> {
    if (src_schema == schema::kObject && target_schema == schema::kInt32 &&
        values.dtype() == arolla::GetQType<float>()) {
      return absl::FailedPreconditionError("float to int32 disabled");
    }
    return schema::CastDataTo(values, target_schema);
  };
  EXPECT_THAT(
      Cast(e_obj, obj_field_s, db, int_s, {}, TestCompatible, no_float_to_int),
      StatusIs(absl::StatusCode::kFailedPrecondition,
               HasSubstr("float to int32 disabled")));

  auto always_compatible = [](const DataItem&, const DataItem&) {
    return true;
  };

  // 3. CastingCallback is not called for struct or OBJECT targets (only leaf
  // targets).
  int cb_calls = 0;
  auto strict_leaf_cb =
      [&](const DataSliceImpl& v, const DataItem& /*src*/,
          const DataItem& target) -> absl::StatusOr<DataSliceImpl> {
    EXPECT_FALSE(target.is_struct_schema());
    EXPECT_NE(target, schema::kObject);
    ++cb_calls;
    return schema::CastDataTo(v, target);
  };
  ASSERT_OK_AND_ASSIGN(auto cb_res, Cast(e_float, float_s, db, int_s, {},
                                         always_compatible, strict_leaf_cb));
  EXPECT_EQ(cb_res.values, e_float);
  EXPECT_EQ(cb_calls, 1);
  // Non-ObjectId value under OBJECT -> struct fails directly without calling
  // cast_data_cb.
  EXPECT_THAT(Cast(DataItem(42), DataItem(schema::kObject), db, int_s, {},
                   TestCompatible, strict_leaf_cb),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast values [42] to schema")));
  EXPECT_EQ(cb_calls, 1);
  // OBJECT targets validate primitives directly without calling cast_data_cb.
  ASSERT_OK_AND_ASSIGN(
      auto obj_cb_res,
      Cast(e_float, float_s, db, DataItem(schema::kObject),
           /*target_schema_db=*/nullptr, {}, TestCompatible, strict_leaf_cb));
  EXPECT_EQ(obj_cb_res.values, e_float);
  EXPECT_EQ(cb_calls, 1);

  // 4. Permissive AreSchemasCompatible cannot bypass struct-source check (e.g.
  // ITEMID -> struct), for both non-empty and empty slices.
  EXPECT_THAT(Cast(e_float, DataItem(schema::kItemId), db, int_s, {},
                   always_compatible),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema ITEMID to")));
  EXPECT_THAT(Cast(DataItem(), DataItem(schema::kItemId), db, int_s, {},
                   always_compatible),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema ITEMID to")));

  // 5. CastingCallback returning a mismatched slice size is rejected.
  auto bad_size_cb =
      [](const DataSliceImpl& /*v*/, const DataItem& /*src*/,
         const DataItem& /*target*/) -> absl::StatusOr<DataSliceImpl> {
    return CreateSlice<int32_t>({1, 2});
  };
  EXPECT_THAT(
      Cast(e_obj, obj_field_s, db, int_s, {}, TestCompatible, bad_size_cb),
      StatusIs(absl::StatusCode::kInternal, HasSubstr("expected 1")));
}

TEST_P(DeepCastDbTest, DiamondSchemaDagEmptyDataIsLinear) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_cur = AllocateSchema();
  DataItem target_ok_cur = AllocateSchema();
  DataItem target_bad_cur = AllocateSchema();
  SetSchemaTriples(*db, {{src_cur, {{"x", DataItem(schema::kInt32)}}},
                         {target_ok_cur, {{"x", DataItem(schema::kFloat64)}}},
                         {target_bad_cur, {{"x", DataItem(schema::kMask)}}}});
  // 35-level diamond DAG (2^35 paths if schema pairs aren't deduplicated on
  // enqueue).
  for (int i = 0; i < 35; ++i) {
    DataItem next_src = AllocateSchema();
    DataItem next_ok = AllocateSchema();
    DataItem next_bad = AllocateSchema();
    SetSchemaTriples(
        *db, {{next_src, {{"a", src_cur}, {"b", src_cur}}},
              {next_ok, {{"a", target_ok_cur}, {"b", target_ok_cur}}},
              {next_bad, {{"a", target_bad_cur}, {"b", target_bad_cur}}}});
    src_cur = next_src;
    target_ok_cur = next_ok;
    target_bad_cur = next_bad;
  }
  ASSERT_OK_AND_ASSIGN(auto ok_res,
                       Cast(DataItem(), src_cur, db, target_ok_cur));
  EXPECT_EQ(ok_res.values, DataItem());
  EXPECT_THAT(Cast(DataItem(), src_cur, db, target_bad_cur),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema INT32 to MASK")));
}

TEST_P(DeepCastDbTest, PassthroughSchemaAndMetadataConflictRejection) {
  DataBagImplPtr src_db = DataBagImpl::CreateEmptyDatabag();
  DataBagImplPtr target_schema_db = DataBagImpl::CreateEmptyDatabag();
  DataItem payload_s = AllocateSchema();
  DataItem src_s = AllocateSchema();
  DataItem target_s = AllocateSchema();
  SetSchemaTriples(*src_db, {{payload_s, {{"k", DataItem(schema::kString)}}},
                             {src_s, {{"s", DataItem(schema::kSchema)}}}});
  SetSchemaTriples(*target_schema_db,
                   {{target_s, {{"s", DataItem(schema::kSchema)}}}});
  DataItem e1(AllocateSingleObject());
  DataItem e2(AllocateSingleObject());
  ASSERT_OK(src_db->SetAttr(e1, "s", payload_s));
  ASSERT_OK(src_db->SetAttr(e2, "s", DataItem(schema::kInt32)));

  // Passthrough struct schema ObjectId is extracted from src_db into result db.
  ASSERT_OK_AND_ASSIGN(auto res, Cast(Slice({e1, e2}), src_s, src_db, target_s,
                                      target_schema_db));
  EXPECT_THAT(res.values, ElementsAre(e1, e2));
  EXPECT_THAT(res.db->GetAttr(e1, "s"), IsOkAndHolds(payload_s));
  EXPECT_THAT(res.db->GetAttr(e2, "s"), IsOkAndHolds(DataItem(schema::kInt32)));
  EXPECT_THAT(res.db->GetSchemaAttr(payload_s, "k"),
              IsOkAndHolds(DataItem(schema::kString)));

  // Casting SCHEMA holding a DType to OBJECT succeeds, while struct schema
  // ObjectId fails.
  ASSERT_OK_AND_ASSIGN(auto dtype_obj_res, CastToObject(e2, src_s, src_db));
  EXPECT_EQ(dtype_obj_res.values, e2);
  {
    DataBagImplPtr expected_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK(SetObjectEntitySchema(*expected_db, e2, {"s"}));
    SetDataTriples(*expected_db, {{e2, {{"s", DataItem(schema::kInt32)}}}});
    EXPECT_THAT(dtype_obj_res.db, DataBagEqual(expected_db));
  }
  EXPECT_THAT(
      CastToObject(e1, src_s, src_db),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("only DType schemas can be converted to OBJECT")));

  // Conflicting passthrough schema (same schema ObjectId with different
  // attribute types in src_db vs target_schema_db) fails via strict merge.
  DataBagImplPtr conflict_src_db = DataBagImpl::CreateEmptyDatabag();
  DataBagImplPtr conflict_target_db = DataBagImpl::CreateEmptyDatabag();
  DataItem shared_s = AllocateSchema();
  SetSchemaTriples(
      *conflict_src_db,
      {{shared_s,
        {{"s", DataItem(schema::kSchema)}, {"x", DataItem(schema::kInt32)}}}});
  SetSchemaTriples(*conflict_target_db,
                   {{shared_s,
                     {{"s", DataItem(schema::kSchema)},
                      {"x", DataItem(schema::kFloat64)}}}});
  DataItem ent(AllocateSingleObject());
  SetDataTriples(*conflict_src_db,
                 {{ent, {{"s", shared_s}, {"x", DataItem(1)}}}});
  EXPECT_THAT(
      Cast(ent, shared_s, conflict_src_db, shared_s, conflict_target_db),
      StatusIs(absl::StatusCode::kFailedPrecondition));

  // Target schema metadata overlapping with a cast object fails via strict
  // merge instead of silently overwriting cast data.
  DataBagImplPtr meta_src_db = DataBagImpl::CreateEmptyDatabag();
  DataBagImplPtr meta_target_db = DataBagImpl::CreateEmptyDatabag();
  DataItem meta_src_s = AllocateSchema();
  DataItem meta_target_s = AllocateSchema();
  DataItem meta_obj_s = AllocateSchema();
  DataItem overlapping_obj(AllocateSingleObject());
  SetSchemaTriples(*meta_src_db,
                   {{meta_src_s, {{"x", DataItem(schema::kInt32)}}}});
  SetDataTriples(*meta_src_db, {{overlapping_obj, {{"x", DataItem(1)}}}});
  SetSchemaTriples(*meta_target_db,
                   {{meta_target_s,
                     {{"x", DataItem(schema::kInt32)},
                      {schema::kSchemaMetadataAttr, overlapping_obj}}},
                    {meta_obj_s, {{"x", DataItem(schema::kInt32)}}}});
  SetDataTriples(*meta_target_db,
                 {{overlapping_obj,
                   {{schema::kSchemaAttr, meta_obj_s}, {"x", DataItem(99)}}}});
  EXPECT_THAT(Cast(overlapping_obj, meta_src_s, meta_src_db, meta_target_s,
                   meta_target_db),
              StatusIs(absl::StatusCode::kFailedPrecondition));
}

TEST_P(DeepCastDbTest, NoFollowSchemasAreRejected) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem ent_s = AllocateSchema();
  DataItem ent_s2 = AllocateSchema();
  SetSchemaTriples(*db, {{ent_s, {{"x", DataItem(schema::kInt32)}}},
                         {ent_s2, {{"x", DataItem(schema::kFloat64)}}}});
  DataItem nf_ent_s(CreateNoFollowWithMainObject(ent_s.value<ObjectId>()));
  DataItem nf_obj_s(ObjectId::NoFollowObjectSchemaId());
  DataItem e(AllocateSingleObject());
  ASSERT_OK(db->SetAttr(e, "x", DataItem(1)));

  // Top-level NoFollow target (including bagless NoFollow(OBJECT)) and source
  // schemas.
  EXPECT_THAT(Cast(e, ent_s, db, nf_obj_s, /*target_schema_db=*/nullptr),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("NoFollow schema")));
  EXPECT_THAT(Cast(e, ent_s, db, nf_obj_s),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("NoFollow schema")));
  EXPECT_THAT(Cast(e, nf_ent_s, db, ent_s2),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("NoFollow schema")));

  // NoFollow schema embedded inside OBJECT slice.
  DataItem nf_obj(AllocateSingleObject());
  ASSERT_OK(db->SetAttr(nf_obj, schema::kSchemaAttr, nf_ent_s));
  EXPECT_THAT(Cast(nf_obj, DataItem(schema::kObject), db, ent_s2),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("NoFollow schema")));

  // Nested NoFollow schema in target entity attribute.
  DataItem src_outer = AllocateSchema();
  DataItem target_outer = AllocateSchema();
  SetSchemaTriples(
      *db, {{src_outer, {{"a", ent_s}}}, {target_outer, {{"a", nf_ent_s}}}});
  EXPECT_THAT(Cast(DataItem(), src_outer, db, target_outer),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("NoFollow schema")));

  // Nested NoFollow schema in source entity attribute.
  DataItem nf_src_outer = AllocateSchema();
  DataItem normal_target_outer = AllocateSchema();
  SetSchemaTriples(*db, {{nf_src_outer, {{"a", nf_ent_s}}},
                         {normal_target_outer, {{"a", ent_s2}}}});
  EXPECT_THAT(Cast(DataItem(), nf_src_outer, db, normal_target_outer),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("NoFollow schema")));
}

TEST_P(DeepCastDbTest, ValidationAndErrorBranches) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem ent_s = AllocateSchema();
  DataItem ent_s2 = AllocateSchema();
  SetSchemaTriples(*db, {{ent_s, {{"x", DataItem(schema::kInt32)}}},
                         {ent_s2, {{"x", DataItem(schema::kFloat64)}}}});
  DataItem obj(AllocateSingleObject());
  ASSERT_OK(db->SetAttr(obj, "x", DataItem(1)));

  // Non-schema source schema.
  EXPECT_THAT(Cast(obj, DataItem(1), db, ent_s2),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected a source schema")));

  // Non-struct / non-OBJECT target schema.
  EXPECT_THAT(Cast(obj, ent_s, db, DataItem(schema::kInt32)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected a struct or OBJECT target")));

  // Empty ITEMID -> OBJECT is rejected directly in CheckSchemasCompatible.
  EXPECT_THAT(CastToObject(DataItem(), DataItem(schema::kItemId), db),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema ITEMID to OBJECT")));

  // Empty struct -> OBJECT skips unreachable nested schemas, while a present
  // entity with a missing disallowed child schema still fails.
  DataItem itemid_ent_s = AllocateSchema();
  SetSchemaTriples(*db, {{itemid_ent_s, {{"id", DataItem(schema::kItemId)}}}});
  ASSERT_OK_AND_ASSIGN(auto empty_itemid_ent_res,
                       CastToObject(DataItem(), itemid_ent_s, db));
  EXPECT_EQ(empty_itemid_ent_res.values, DataItem());
  EXPECT_THAT(empty_itemid_ent_res.db,
              DataBagEqual(DataBagImpl::CreateEmptyDatabag()));
  EXPECT_THAT(CastToObject(DataItem(AllocateSingleObject()), itemid_ent_s, db),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema ITEMID to OBJECT")));

  // Corrupt primitive stored under struct schema -> OBJECT is rejected.
  EXPECT_THAT(CastToObject(DataItem(123), ent_s, db),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot convert values")));
  // Implicit target schema.
  ASSERT_OK_AND_ASSIGN(
      DataItem implicit_s,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          obj, schema::kImplicitSchemaSeed));
  EXPECT_THAT(Cast(obj, ent_s, db, implicit_s),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("implicit schema")));

  // Struct target schema with null target_schema_databag.
  EXPECT_THAT(Cast(obj, ent_s, db, ent_s2, /*target_schema_db=*/nullptr),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("requires a non-null DataBag")));

  // Empty NONE and OBJECT slices succeed and still extract target schema.
  DataBagImplPtr empty_src_db = DataBagImpl::CreateEmptyDatabag();
  for (const DataItem& empty_src_schema :
       {DataItem(schema::kNone), DataItem(schema::kObject)}) {
    SCOPED_TRACE(empty_src_schema);
    ASSERT_OK_AND_ASSIGN(auto empty_res, Cast(DataItem(), empty_src_schema,
                                              empty_src_db, ent_s2, db));
    EXPECT_EQ(empty_res.values, DataItem());
    EXPECT_THAT(empty_res.db->GetSchemaAttr(ent_s2, "x"),
                IsOkAndHolds(DataItem(schema::kFloat64)));
  }

  // OBJECT with non-ObjectId in __schema__ attribute.
  DataItem bad_obj(AllocateSingleObject());
  ASSERT_OK(
      db->SetAttr(bad_obj, schema::kSchemaAttr, DataItem(schema::kInt32)));
  EXPECT_THAT(Cast(bad_obj, DataItem(schema::kObject), db, ent_s2),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("unsupported schema found during traversal")));

  // Non-missing values under NONE schema rejected for both OBJECT and
  // non-OBJECT targets.
  EXPECT_THAT(CastToObject(DataItem(1), DataItem(schema::kNone), empty_src_db),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected missing values for NONE schema")));
  EXPECT_THAT(Cast(obj, DataItem(schema::kNone), db, ent_s2),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected missing values for NONE schema")));

  // Primitive type mismatch under OBJECT target.
  DataItem bad_prim(AllocateSingleObject());
  ASSERT_OK(db->SetAttr(bad_prim, "x", DataItem(arolla::Text("oops"))));
  EXPECT_THAT(CastToObject(bad_prim, ent_s, db),
              StatusIs(absl::StatusCode::kInvalidArgument, HasSubstr("INT32")));

  // Non-ObjectId value under struct -> struct rejected.
  EXPECT_THAT(Cast(DataItem(42), ent_s, db, ent_s2),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast values [42] to schema")));

  // Schema ObjectIds (small-alloc and big-alloc) rejected by
  // RejectSchemaObjects (for struct and OBJECT sources, and struct and OBJECT
  // targets).
  for (const DataItem& src_schema : {ent_s, DataItem(schema::kObject)}) {
    SCOPED_TRACE(src_schema);
    EXPECT_THAT(Cast(ent_s, src_schema, db, ent_s2),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         HasSubstr("cannot cast schema value")));
    EXPECT_THAT(
        CastToObject(ent_s, src_schema, db),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("only DType schemas can be converted to OBJECT")));
  }
  // Mixed OBJECT slice containing a primitive and a struct schema ObjectId is
  // rejected when casting to OBJECT.
  EXPECT_THAT(
      CastToObject(Slice({DataItem(1), ent_s}), DataItem(schema::kObject), db),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("only DType schemas can be converted to OBJECT")));
  AllocationId big_schema_alloc = AllocateExplicitSchemas(4);
  DataSliceImpl big_schemas_slice =
      Slice({DataItem(big_schema_alloc.ObjectByOffset(0)),
             DataItem(big_schema_alloc.ObjectByOffset(1))});
  EXPECT_THAT(Cast(big_schemas_slice, ent_s, db, ent_s2),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema value")));
  EXPECT_THAT(
      CastToObject(big_schemas_slice, ent_s, db),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("only DType schemas can be converted to OBJECT")));
}

TEST_P(DeepCastDbTest, InvalidPrimitiveDataUnderPrimitiveSourceSchemaFails) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();
  DataItem src_s = AllocateSchema();
  DataItem target_s = AllocateSchema();
  SetSchemaTriples(*db, {{src_s, {{"x", DataItem(schema::kInt32)}}},
                         {target_s, {{"x", DataItem(schema::kString)}}}});
  DataItem obj(AllocateSingleObject());
  // Store a float under an INT32 schema; CastDataTo(float, STRING) would
  // otherwise succeed without ValidatePrimitiveTypes.
  ASSERT_OK(db->SetAttr(obj, "x", DataItem(1.5f)));

  EXPECT_THAT(Cast(obj, src_s, db, target_s),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST_P(DeepCastDbTest, StructToItemIdMissingNestedStructAndStructDictKeys) {
  DataBagImplPtr db = DataBagImpl::CreateEmptyDatabag();

  // 1. Struct attr cast to ITEMID does not traverse or extract child attrs.
  DataItem child_src_s = AllocateSchema();
  DataItem parent_src_s = AllocateSchema();
  DataItem parent_itemid_target_s = AllocateSchema();
  SetSchemaTriples(
      *db, {{child_src_s, {{"v", DataItem(schema::kInt32)}}},
            {parent_src_s, {{"child", child_src_s}}},
            {parent_itemid_target_s, {{"child", DataItem(schema::kItemId)}}}});
  DataItem child(AllocateSingleObject());
  DataItem parent(AllocateSingleObject());
  SetDataTriples(
      *db, {{child, {{"v", DataItem(42)}}}, {parent, {{"child", child}}}});

  auto allow_struct_to_itemid = [](const DataItem& from, const DataItem& to) {
    return (from.is_struct_schema() && to == schema::kItemId) ||
           TestCompatible(from, to);
  };
  ASSERT_OK_AND_ASSIGN(auto itemid_res,
                       Cast(parent, parent_src_s, db, parent_itemid_target_s,
                            {}, allow_struct_to_itemid));
  EXPECT_THAT(itemid_res.db->GetAttr(parent, "child"), IsOkAndHolds(child));
  EXPECT_THAT(itemid_res.db->GetAttr(child, "v"), IsOkAndHolds(DataItem()));
  EXPECT_THAT(itemid_res.db->GetSchemaAttrAllowMissing(child_src_s, "v"),
              IsOkAndHolds(DataItem()));

  // 2. Non-empty entity with an all-missing nested struct attr still validates
  // the nested struct schema recursively.
  DataItem child_ok_s = AllocateSchema();
  DataItem child_bad_s = AllocateSchema();
  DataItem parent_ok_target_s = AllocateSchema();
  DataItem parent_bad_target_s = AllocateSchema();
  SetSchemaTriples(*db, {{child_ok_s, {{"v", DataItem(schema::kFloat64)}}},
                         {child_bad_s, {{"v", DataItem(schema::kMask)}}},
                         {parent_ok_target_s, {{"child", child_ok_s}}},
                         {parent_bad_target_s, {{"child", child_bad_s}}}});
  DataItem parent_no_child(AllocateSingleObject());
  ASSERT_OK_AND_ASSIGN(
      auto missing_nested_res,
      Cast(parent_no_child, parent_src_s, db, parent_ok_target_s));
  EXPECT_EQ(missing_nested_res.values, parent_no_child);
  EXPECT_THAT(missing_nested_res.db->GetAttr(parent_no_child, "child"),
              IsOkAndHolds(DataItem()));
  EXPECT_THAT(missing_nested_res.db->GetSchemaAttr(child_ok_s, "v"),
              IsOkAndHolds(DataItem(schema::kFloat64)));
  EXPECT_THAT(Cast(parent_no_child, parent_src_s, db, parent_bad_target_s),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast schema INT32 to MASK")));

  // 3. Dict with struct keys traverses and casts key entities.
  ASSERT_OK_AND_ASSIGN(
      DataItem src_dict_s,
      db->CreateDictSchema(child_src_s, DataItem(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(
      DataItem target_dict_s,
      db->CreateDictSchema(child_ok_s, DataItem(schema::kInt64)));
  DataItem dict(AllocateSingleDict());
  ASSERT_OK(db->SetInDict(dict, child, DataItem(7)));
  ASSERT_OK_AND_ASSIGN(auto dict_res,
                       Cast(dict, src_dict_s, db, target_dict_s));
  EXPECT_THAT(dict_res.db->GetFromDict(dict, child),
              IsOkAndHolds(DataItem(int64_t{7})));
  EXPECT_THAT(dict_res.db->GetAttr(child, "v"), IsOkAndHolds(DataItem(42.0)));
}

}  // namespace
}  // namespace koladata::internal
