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

#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/status/status_macros.h"
#include "absl/status/status_matchers.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/util/text.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/schema_utils.h"
#include "koladata/internal/testing/deep_op_utils.h"
#include "koladata/internal/testing/matchers.h"

namespace koladata::internal::deep_cast_internal {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::koladata::internal::testing::IsEquivalentTo;
using ::testing::_;
using ::testing::AllOf;
using ::testing::ElementsAre;
using ::testing::Eq;
using ::testing::Field;
using ::testing::HasSubstr;
using ::testing::IsEmpty;
using ::testing::Matcher;
using ::testing::Optional;
using ::testing::Pair;
using ::testing::Property;
using ::testing::UnorderedElementsAre;
using ::testing::VariantWith;

using ::koladata::internal::testing::deep_op_utils::DbParam;
using ::koladata::internal::testing::deep_op_utils::DeepOpTest;
using ::koladata::internal::testing::deep_op_utils::kFallbackDb;
using ::koladata::internal::testing::deep_op_utils::kMainDb;
using ::koladata::internal::testing::deep_op_utils::test_param_values;

using ObjectGroup = DeepCastHelper::ObjectGroup;
using ListTransition = DeepCastHelper::ListTransition;
using DictTransition = DeepCastHelper::DictTransition;
using EntityAttrTransition = DeepCastHelper::EntityAttrTransition;

struct RecordedEntityAttrTransition {
  DataSliceImpl objects;
  std::string attr_name;
  DataSliceImpl values;
  DataItem src_attr_schema;
  DataItem target_attr_schema;
};

using RecordedTransition =
    std::variant<ListTransition, DictTransition, RecordedEntityAttrTransition>;

DataItem TextItem(absl::string_view text) {
  return DataItem(arolla::Text(text));
}

DataSliceImpl Slice(absl::Span<const DataItem> items) {
  return DataSliceImpl::Create(items);
}

template <typename ObjectsMatcher>
Matcher<const ObjectGroup&> UniformGroupIs(ObjectsMatcher objects,
                                           const DataItem& schema) {
  return AllOf(
      Field("kind", &ObjectGroup::kind, Eq(ObjectGroup::Kind::kUniform)),
      Field("objects", &ObjectGroup::objects, objects),
      Field("schema", &ObjectGroup::schema, Eq(schema)));
}

template <typename ObjectsMatcher, typename SchemasMatcher>
Matcher<const ObjectGroup&> BigAllocGroupIs(ObjectsMatcher objects,
                                            SchemasMatcher schemas) {
  return AllOf(
      Field("kind", &ObjectGroup::kind, Eq(ObjectGroup::Kind::kBigAlloc)),
      Field("objects", &ObjectGroup::objects, objects),
      Field("schemas", &ObjectGroup::schemas, schemas));
}

template <typename ObjectsMatcher, typename ValuesMatcher>
Matcher<const RecordedTransition&> EntityAttrTransitionIs(
    ObjectsMatcher objects, absl::string_view attr_name, ValuesMatcher values,
    const DataItem& src_attr_schema, const DataItem& target_attr_schema) {
  return VariantWith<RecordedEntityAttrTransition>(AllOf(
      Field("objects", &RecordedEntityAttrTransition::objects, objects),
      Field("attr_name", &RecordedEntityAttrTransition::attr_name,
            Eq(attr_name)),
      Field("values", &RecordedEntityAttrTransition::values, values),
      Field("src_attr_schema", &RecordedEntityAttrTransition::src_attr_schema,
            Eq(src_attr_schema)),
      Field("target_attr_schema",
            &RecordedEntityAttrTransition::target_attr_schema,
            Eq(target_attr_schema))));
}

template <typename PresentListsMatcher, typename ItemsMatcher,
          typename EdgeMatcher>
Matcher<const RecordedTransition&> ListTransitionIs(
    PresentListsMatcher present_lists, ItemsMatcher items, EdgeMatcher edge,
    const DataItem& src_item_schema, const DataItem& target_item_schema) {
  return VariantWith<ListTransition>(AllOf(
      Field("present_lists", &ListTransition::present_lists, present_lists),
      Field("items", &ListTransition::items, items),
      Field("edge", &ListTransition::edge, edge),
      Field("src_item_schema", &ListTransition::src_item_schema,
            Eq(src_item_schema)),
      Field("target_item_schema", &ListTransition::target_item_schema,
            Eq(target_item_schema))));
}

template <typename ExpandedDictsMatcher, typename KeysMatcher,
          typename ValuesMatcher>
Matcher<const RecordedTransition&> DictTransitionIs(
    ExpandedDictsMatcher expanded_dicts, KeysMatcher keys, ValuesMatcher values,
    const DataItem& src_keys_schema, const DataItem& src_values_schema,
    const DataItem& target_keys_schema, const DataItem& target_values_schema) {
  return VariantWith<DictTransition>(AllOf(
      Field("expanded_dicts", &DictTransition::expanded_dicts, expanded_dicts),
      Field("keys", &DictTransition::keys, keys),
      Field("values", &DictTransition::values, values),
      Field("src_keys_schema", &DictTransition::src_keys_schema,
            Eq(src_keys_schema)),
      Field("src_values_schema", &DictTransition::src_values_schema,
            Eq(src_values_schema)),
      Field("target_keys_schema", &DictTransition::target_keys_schema,
            Eq(target_keys_schema)),
      Field("target_values_schema", &DictTransition::target_values_schema,
            Eq(target_values_schema))));
}

absl::Status RunWithHelper(
    DbParam db_param, const DataBagImplPtr& src_db,
    const DataBagImplPtr& target_schema_db, DeepCastParams params,
    absl::FunctionRef<absl::Status(DeepCastHelper&)> fn) {
  DataBagImplPtr empty_src = DataBagImpl::CreateEmptyDatabag();
  DataBagImplPtr empty_target = DataBagImpl::CreateEmptyDatabag();
  const DataBagImpl& main_src = db_param == kMainDb ? *src_db : *empty_src;
  const DataBagImpl* fb_src =
      db_param == kMainDb ? empty_src.get() : src_db.get();
  const DataBagImpl& main_target =
      db_param == kMainDb ? *target_schema_db : *empty_target;
  const DataBagImpl* fb_target =
      db_param == kMainDb ? empty_target.get() : target_schema_db.get();
  std::vector<const DataBagImpl*> src_fbs = {fb_src};
  std::vector<const DataBagImpl*> target_schema_fbs = {fb_target};
  DeepCastHelper helper(main_src, src_fbs, main_target, target_schema_fbs,
                        params);
  return fn(helper);
}

absl::StatusOr<std::vector<ObjectGroup>> CollectObjectGroups(
    DbParam db_param, const DataBagImplPtr& db, DataSliceImpl objects,
    DeepCastParams params = {}) {
  std::vector<ObjectGroup> groups;
  RETURN_IF_ERROR(
      RunWithHelper(db_param, db, db, params, [&](DeepCastHelper& helper) {
        return helper.ForEachObjectGroup(std::move(objects),
                                         [&](ObjectGroup group) {
                                           groups.push_back(std::move(group));
                                           return absl::OkStatus();
                                         });
      }));
  return groups;
}

absl::StatusOr<std::vector<RecordedTransition>> CollectTransitions(
    DbParam db_param, const DataBagImplPtr& src_db,
    const DataBagImplPtr& target_schema_db, DeepCastParams params,
    absl::FunctionRef<absl::Status(DeepCastHelper&,
                                   DeepCastHelper::ChildCallback)>
        for_each_child) {
  std::vector<RecordedTransition> transitions;
  absl::Status status = RunWithHelper(
      db_param, src_db, target_schema_db, params, [&](DeepCastHelper& helper) {
        return for_each_child(
            helper, [&](const DeepCastHelper::ChildTransition& transition) {
              if (const auto* t =
                      std::get_if<EntityAttrTransition>(&transition)) {
                transitions.push_back(RecordedEntityAttrTransition{
                    .objects = t->objects,
                    .attr_name = std::string(t->attr_name),
                    .values = t->values,
                    .src_attr_schema = t->src_attr_schema,
                    .target_attr_schema = t->target_attr_schema});
              } else if (const auto* t =
                             std::get_if<ListTransition>(&transition)) {
                transitions.push_back(*t);
              } else {
                transitions.push_back(std::get<DictTransition>(transition));
              }
              return absl::OkStatus();
            });
      });
  if (!status.ok()) {
    EXPECT_THAT(transitions, IsEmpty());
    return status;
  }
  return transitions;
}

class DeepCastHelperTest : public DeepOpTest {
 protected:
  absl::StatusOr<std::vector<ObjectGroup>> ObjectGroups(
      const DataBagImplPtr& db, DataSliceImpl objects,
      DeepCastParams params = {}) {
    return CollectObjectGroups(GetParam().db_param, db, std::move(objects),
                               params);
  }

  absl::StatusOr<std::vector<RecordedTransition>> ChildrenOfEntities(
      const DataBagImplPtr& src_db, const DataBagImplPtr& target_schema_db,
      const DataSliceImpl& entities, const DataItem& src_schema,
      const DataItem& target_schema, DeepCastParams params = {}) {
    return CollectTransitions(
        GetParam().db_param, src_db, target_schema_db, params,
        [&](DeepCastHelper& helper, DeepCastHelper::ChildCallback cb) {
          return helper.ForEachChildOfEntities(entities, src_schema,
                                               target_schema, cb);
        });
  }
};

INSTANTIATE_TEST_SUITE_P(MainOrFallback, DeepCastHelperTest,
                         ::testing::ValuesIn(test_param_values));

class DeepCastHelperDbTest : public ::testing::TestWithParam<DbParam> {
 protected:
  static DataItem AllocateSchema() {
    return DataItem(AllocateExplicitSchema());
  }

  absl::StatusOr<std::vector<ObjectGroup>> ObjectGroups(
      const DataBagImplPtr& db, DataSliceImpl objects,
      DeepCastParams params = {}) {
    return CollectObjectGroups(GetParam(), db, std::move(objects), params);
  }

  absl::StatusOr<std::vector<RecordedTransition>> ChildrenOfObjects(
      const DataBagImplPtr& db, const DataSliceImpl& objects,
      const DataSliceImpl& object_schemas, const DataItem& target_schema,
      DeepCastParams params = {},
      const DataBagImplPtr& target_schema_db = nullptr) {
    return CollectTransitions(
        GetParam(), db, target_schema_db != nullptr ? target_schema_db : db,
        params, [&](DeepCastHelper& helper, DeepCastHelper::ChildCallback cb) {
          return helper.ForEachChildOfObjects(objects, object_schemas,
                                              target_schema, cb);
        });
  }
};

INSTANTIATE_TEST_SUITE_P(MainOrFallback, DeepCastHelperDbTest,
                         ::testing::Values(kMainDb, kFallbackDb));

TEST_P(DeepCastHelperTest, ForEachObjectGroupUniformBigAllocAndContainers) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto entities = AllocateEmptyObjects(2);
  auto uniform_schema = AllocateSchema();
  // Big allocation (> kSmallAllocMaxCapacity) of entity schemas sharing one
  // allocation ID with distinct ObjectIds.
  DataSliceImpl big_objs = AllocateEmptyObjects(2);
  AllocationId big_entity_alloc = AllocateExplicitSchemas(4);
  DataItem big_schema_0(big_entity_alloc.ObjectByOffset(0));
  DataItem big_schema_1(big_entity_alloc.ObjectByOffset(1));
  // Big allocation of container schemas (lists) to verify container
  // allocations are split into uniform groups.
  DataSliceImpl big_lists = AllocateEmptyLists(2);
  AllocationId big_list_alloc = AllocateExplicitSchemas(4);
  DataItem big_list_schema_0(big_list_alloc.ObjectByOffset(0));
  DataItem big_list_schema_1(big_list_alloc.ObjectByOffset(1));

  ASSERT_OK(db->SetAttr(entities[0], schema::kSchemaAttr, uniform_schema));
  ASSERT_OK(db->SetAttr(entities[1], schema::kSchemaAttr, uniform_schema));
  ASSERT_OK(db->SetAttr(big_objs[0], schema::kSchemaAttr, big_schema_0));
  ASSERT_OK(db->SetAttr(big_objs[1], schema::kSchemaAttr, big_schema_1));
  ASSERT_OK(db->SetAttr(big_lists[0], schema::kSchemaAttr, big_list_schema_0));
  ASSERT_OK(db->SetAttr(big_lists[1], schema::kSchemaAttr, big_list_schema_1));
  SetSchemaTriples(
      *db, {{uniform_schema, {{"x", DataItem(schema::kInt32)}}},
            {big_schema_0, {{"x", DataItem(schema::kInt32)}}},
            {big_schema_1, {{"x", DataItem(schema::kFloat32)}}},
            {big_list_schema_0,
             {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}},
            {big_list_schema_1,
             {{schema::kListItemsSchemaAttr, DataItem(schema::kString)}}}});

  DataSliceImpl all_objs = Slice({entities[0], entities[1], big_objs[0],
                                  big_objs[1], big_lists[0], big_lists[1]});

  EXPECT_THAT(
      ObjectGroups(db, all_objs),
      IsOkAndHolds(UnorderedElementsAre(
          UniformGroupIs(IsEquivalentTo(Slice({entities[0], entities[1]})),
                         uniform_schema),
          BigAllocGroupIs(IsEquivalentTo(Slice({big_objs[0], big_objs[1]})),
                          IsEquivalentTo(Slice({big_schema_0, big_schema_1}))),
          UniformGroupIs(IsEquivalentTo(Slice({big_lists[0]})),
                         big_list_schema_0),
          UniformGroupIs(IsEquivalentTo(Slice({big_lists[1]})),
                         big_list_schema_1))));
}

TEST_P(DeepCastHelperTest, ForEachObjectGroupEmpty) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  EXPECT_THAT(ObjectGroups(db, DataSliceImpl::CreateEmptyAndUnknownType(0)),
              IsOkAndHolds(IsEmpty()));
}

TEST_P(DeepCastHelperDbTest, ForEachObjectGroupErrors) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto objs = DataSliceImpl::AllocateEmptyObjects(6);
  auto regular_schema = AllocateSchema();
  ASSERT_OK_AND_ASSIGN(DataItem nf_schema,
                       schema::NoFollowSchemaItem(regular_schema));
  auto non_schema_big = DataSliceImpl::AllocateEmptyObjects(4);

  // objs[0]: missing __schema__
  // objs[1]: non-ObjectId __schema__ (e.g. DType)
  ASSERT_OK(
      db->SetAttr(objs[1], schema::kSchemaAttr, DataItem(schema::kInt32)));
  // objs[2]: NoFollow schema
  ASSERT_OK(db->SetAttr(objs[2], schema::kSchemaAttr, nf_schema));
  // objs[3]: non-schema ObjectId (small alloc)
  ASSERT_OK(db->SetAttr(objs[3], schema::kSchemaAttr,
                        DataItem(AllocateSingleObject())));
  // objs[4], objs[5]: distinct non-schema ObjectIds from one big allocation
  ASSERT_OK(db->SetAttr(objs[4], schema::kSchemaAttr, non_schema_big[0]));
  ASSERT_OK(db->SetAttr(objs[5], schema::kSchemaAttr, non_schema_big[1]));

  EXPECT_THAT(ObjectGroups(db, Slice({objs[0]})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("missing __schema__")));
  EXPECT_THAT(ObjectGroups(db, Slice({objs[1]})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("unsupported schema found during traversal")));
  EXPECT_THAT(ObjectGroups(db, Slice({objs[2]})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("NoFollow schema")));
  EXPECT_THAT(ObjectGroups(db, Slice({objs[3]})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("unsupported schema found during traversal")));
  EXPECT_THAT(ObjectGroups(db, Slice({objs[4], objs[5]})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("unsupported schema found during traversal")));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesExactMatch) {
  auto src_db = DataBagImpl::CreateEmptyDatabag();
  auto target_schema_db = DataBagImpl::CreateEmptyDatabag();
  auto objs = AllocateEmptyObjects(2);
  auto src_schema = AllocateSchema();
  auto target_schema = AllocateSchema();

  SetDataTriples(*src_db, {{objs[0], {{"a", DataItem(1)}, {"b", DataItem(2)}}},
                           {objs[1], {{"a", DataItem(3)}}}});
  SetSchemaTriples(
      *src_db,
      {{src_schema,
        {{"a", DataItem(schema::kInt32)}, {"b", DataItem(schema::kInt32)}}}});
  SetSchemaTriples(
      *target_schema_db,
      {{target_schema,
        {{"a", DataItem(schema::kFloat32)}, {"b", DataItem(schema::kInt64)}}}});

  EXPECT_THAT(ChildrenOfEntities(src_db, target_schema_db, objs, src_schema,
                                 target_schema),
              IsOkAndHolds(UnorderedElementsAre(
                  EntityAttrTransitionIs(
                      IsEquivalentTo(objs), "a",
                      IsEquivalentTo(CreateSlice<int>({1, 3})),
                      DataItem(schema::kInt32), DataItem(schema::kFloat32)),
                  EntityAttrTransitionIs(
                      IsEquivalentTo(objs), "b",
                      IsEquivalentTo(CreateSlice<int>({2, std::nullopt})),
                      DataItem(schema::kInt32), DataItem(schema::kInt64)))));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesRejectsExtraAndMissingAttrs) {
  auto src_db = DataBagImpl::CreateEmptyDatabag();
  auto target_schema_db = DataBagImpl::CreateEmptyDatabag();
  auto objs = AllocateEmptyObjects(2);
  auto src_schema = AllocateSchema();
  auto target_schema = AllocateSchema();

  SetSchemaTriples(
      *src_db,
      {{src_schema,
        {{"a", DataItem(schema::kInt32)}, {"b", DataItem(schema::kInt32)}}}});
  SetSchemaTriples(*target_schema_db, {{target_schema,
                                        {{"a", DataItem(schema::kFloat32)},
                                         {"c", DataItem(schema::kString)},
                                         {"z", DataItem(schema::kInt64)}}}});

  // Strict: rejects extra attr 'b'.
  EXPECT_THAT(ChildrenOfEntities(src_db, target_schema_db, objs, src_schema,
                                 target_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("attribute 'b' is missing in target schema")));

  // allow_removing_attrs=true: rejects missing source attrs deterministically
  // ('c' before 'z') and fails fast with zero callback invocations.
  EXPECT_THAT(ChildrenOfEntities(src_db, target_schema_db, objs, src_schema,
                                 target_schema,
                                 DeepCastParams{.allow_removing_attrs = true}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("attribute 'c' is missing in source schema")));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesAllowsRemovingAndNewAttrs) {
  auto src_db = DataBagImpl::CreateEmptyDatabag();
  auto target_schema_db = DataBagImpl::CreateEmptyDatabag();
  auto objs = AllocateEmptyObjects(2);
  auto src_schema = AllocateSchema();
  auto target_schema = AllocateSchema();

  SetDataTriples(*src_db, {{objs[0], {{"a", DataItem(1)}, {"b", DataItem(2)}}},
                           {objs[1], {{"a", DataItem(3)}}}});
  SetSchemaTriples(
      *src_db,
      {{src_schema,
        {{"a", DataItem(schema::kInt32)}, {"b", DataItem(schema::kInt32)}}}});
  SetSchemaTriples(*target_schema_db, {{target_schema,
                                        {{"a", DataItem(schema::kFloat32)},
                                         {"c", DataItem(schema::kString)}}}});

  EXPECT_THAT(
      ChildrenOfEntities(src_db, target_schema_db, objs, src_schema,
                         target_schema,
                         DeepCastParams{.allow_removing_attrs = true,
                                        .allow_new_attrs = true}),
      IsOkAndHolds(ElementsAre(EntityAttrTransitionIs(
          IsEquivalentTo(objs), "a", IsEquivalentTo(CreateSlice<int>({1, 3})),
          DataItem(schema::kInt32), DataItem(schema::kFloat32)))));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesEmptyStaticValidation) {
  auto src_db = DataBagImpl::CreateEmptyDatabag();
  auto target_schema_db = DataBagImpl::CreateEmptyDatabag();
  auto src_schema = AllocateSchema();
  auto target_schema = AllocateSchema();

  SetSchemaTriples(*src_db, {{src_schema, {{"a", DataItem(schema::kInt32)}}}});
  SetSchemaTriples(*target_schema_db,
                   {{target_schema, {{"a", DataItem(schema::kFloat32)}}}});

  EXPECT_THAT(ChildrenOfEntities(src_db, target_schema_db,
                                 DataSliceImpl::CreateEmptyAndUnknownType(0),
                                 src_schema, target_schema),
              IsOkAndHolds(ElementsAre(EntityAttrTransitionIs(
                  Property(&DataSliceImpl::size, 0), "a",
                  Property(&DataSliceImpl::size, 0), DataItem(schema::kInt32),
                  DataItem(schema::kFloat32)))));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesListItems) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto lists = AllocateEmptyLists(3);
  auto list_src = AllocateSchema();
  auto list_target = AllocateSchema();

  // lists[0] has [10, 20], lists[1] is unset, lists[2] is empty [].
  ASSERT_OK(db->ExtendList(lists[0], CreateSlice<int>({10, 20})));
  ASSERT_OK(
      db->ExtendList(lists[2], DataSliceImpl::CreateEmptyAndUnknownType(0)));
  SetSchemaTriples(
      *db,
      {{list_src, {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}},
       {list_target,
        {{schema::kListItemsSchemaAttr, DataItem(schema::kFloat32)}}}});

  // Mixed set/unset/empty: filters out unset lists[1] and preserves edge.
  EXPECT_THAT(ChildrenOfEntities(db, db, lists, list_src, list_target),
              IsOkAndHolds(ElementsAre(ListTransitionIs(
                  IsEquivalentTo(Slice({lists[0], DataItem(), lists[2]})),
                  IsEquivalentTo(CreateSlice<int>({10, 20})), Optional(_),
                  DataItem(schema::kInt32), DataItem(schema::kFloat32)))));

  // All-present list slice keeps all lists without masking.
  EXPECT_THAT(ChildrenOfEntities(db, db, Slice({lists[0], lists[2]}), list_src,
                                 list_target),
              IsOkAndHolds(ElementsAre(ListTransitionIs(
                  IsEquivalentTo(Slice({lists[0], lists[2]})),
                  IsEquivalentTo(CreateSlice<int>({10, 20})), Optional(_),
                  DataItem(schema::kInt32), DataItem(schema::kFloat32)))));

  // Empty list slice and unset-only list slice yield nullopt edge.
  auto expected_empty_list = ElementsAre(ListTransitionIs(
      Property(&DataSliceImpl::size, 0), Property(&DataSliceImpl::size, 0),
      Eq(std::nullopt), DataItem(schema::kInt32), DataItem(schema::kFloat32)));
  EXPECT_THAT(
      ChildrenOfEntities(db, db, DataSliceImpl::CreateEmptyAndUnknownType(0),
                         list_src, list_target),
      IsOkAndHolds(expected_empty_list));
  EXPECT_THAT(
      ChildrenOfEntities(db, db, Slice({lists[1]}), list_src, list_target),
      IsOkAndHolds(expected_empty_list));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesDictEntries) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto dicts = AllocateEmptyDicts(2);
  auto dict_src = AllocateSchema();
  auto dict_target = AllocateSchema();

  // dicts[0] has {"k1": 1, "k2": 2}, dicts[1] is empty.
  ASSERT_OK(db->SetInDict(dicts[0], TextItem("k1"), DataItem(1)));
  ASSERT_OK(db->SetInDict(dicts[0], TextItem("k2"), DataItem(2)));
  SetSchemaTriples(
      *db, {{dict_src,
             {{schema::kDictKeysSchemaAttr, DataItem(schema::kString)},
              {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}},
            {dict_target,
             {{schema::kDictKeysSchemaAttr, DataItem(schema::kString)},
              {schema::kDictValuesSchemaAttr, DataItem(schema::kFloat32)}}}});

  // Empty dict slice and all-empty-dict slice yield empty entries.
  auto expected_empty_dict = ElementsAre(DictTransitionIs(
      Property(&DataSliceImpl::size, 0), Property(&DataSliceImpl::size, 0),
      Property(&DataSliceImpl::size, 0), DataItem(schema::kString),
      DataItem(schema::kInt32), DataItem(schema::kString),
      DataItem(schema::kFloat32)));
  EXPECT_THAT(
      ChildrenOfEntities(db, db, DataSliceImpl::CreateEmptyAndUnknownType(0),
                         dict_src, dict_target),
      IsOkAndHolds(expected_empty_dict));
  EXPECT_THAT(
      ChildrenOfEntities(db, db, Slice({dicts[1]}), dict_src, dict_target),
      IsOkAndHolds(expected_empty_dict));

  // Non-empty dicts yield aligned expanded_dicts, keys, and values.
  ASSERT_OK_AND_ASSIGN(
      std::vector<RecordedTransition> transitions,
      ChildrenOfEntities(db, db, dicts, dict_src, dict_target));
  ASSERT_EQ(transitions.size(), 1);
  const auto& t = std::get<DictTransition>(transitions[0]);
  EXPECT_THAT(t.expanded_dicts, IsEquivalentTo(Slice({dicts[0], dicts[0]})));
  EXPECT_EQ(t.src_keys_schema, DataItem(schema::kString));
  EXPECT_EQ(t.src_values_schema, DataItem(schema::kInt32));
  EXPECT_EQ(t.target_keys_schema, DataItem(schema::kString));
  EXPECT_EQ(t.target_values_schema, DataItem(schema::kFloat32));
  ASSERT_EQ(t.keys.size(), 2);
  ASSERT_EQ(t.values.size(), 2);
  std::vector<std::pair<DataItem, DataItem>> entries = {
      {t.keys[0], t.values[0]}, {t.keys[1], t.values[1]}};
  EXPECT_THAT(entries, UnorderedElementsAre(Pair(TextItem("k1"), DataItem(1)),
                                            Pair(TextItem("k2"), DataItem(2))));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesKindMismatches) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto lists = AllocateEmptyLists(1);
  auto dicts = AllocateEmptyDicts(1);
  auto list_schema = AllocateSchema();
  auto dict_schema = AllocateSchema();
  auto entity_schema = AllocateSchema();

  SetSchemaTriples(
      *db, {{list_schema,
             {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}},
            {dict_schema,
             {{schema::kDictKeysSchemaAttr, DataItem(schema::kString)},
              {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}},
            {entity_schema, {{"x", DataItem(schema::kInt32)}}}});

  EXPECT_THAT(ChildrenOfEntities(db, db, lists, list_schema, entity_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       AllOf(HasSubstr("cannot cast list schema"),
                             HasSubstr("to entity schema"))));
  for (bool allow_dict : {false, true}) {
    EXPECT_THAT(ChildrenOfEntities(db, db, dicts, dict_schema, list_schema,
                                   {.allow_dict_as_entity = allow_dict}),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         AllOf(HasSubstr("cannot cast dict schema"),
                               HasSubstr("to list schema"))));
  }
  EXPECT_THAT(ChildrenOfEntities(db, db, dicts, dict_schema, entity_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       AllOf(HasSubstr("cannot cast dict schema"),
                             HasSubstr("to entity schema"))));
  EXPECT_THAT(
      ChildrenOfEntities(db, db, DataSliceImpl::CreateEmptyAndUnknownType(0),
                         entity_schema, dict_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               AllOf(HasSubstr("cannot cast entity schema"),
                     HasSubstr("to dict schema"))));
}

TEST_P(DeepCastHelperDbTest, ForEachChildOfObjectsSplitsByAttrSchema) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  DataSliceImpl objs = DataSliceImpl::AllocateEmptyObjects(3);
  AllocationId schema_alloc = AllocateExplicitSchemas(4);
  DataSliceImpl obj_schemas = Slice({DataItem(schema_alloc.ObjectByOffset(0)),
                                     DataItem(schema_alloc.ObjectByOffset(1)),
                                     DataItem(schema_alloc.ObjectByOffset(2))});
  auto target_schema = AllocateSchema();

  DeepOpTest::SetDataTriples(
      *db, {{objs[0], {{"x", DataItem(1)}}},
            {objs[1], {{"x", TextItem("2")}}},
            {objs[2], {{"x", DataItem(3)}, {"extra", DataItem(9)}}}});
  DeepOpTest::SetSchemaTriples(
      *db,
      {{obj_schemas[0], {{"x", DataItem(schema::kInt32)}}},
       {obj_schemas[1], {{"x", DataItem(schema::kString)}}},
       {obj_schemas[2],
        {{"x", DataItem(schema::kInt32)}, {"extra", DataItem(schema::kInt32)}}},
       {target_schema,
        {{"x", DataItem(schema::kFloat32)},
         {"missing_attr", DataItem(schema::kInt32)}}}});

  EXPECT_THAT(ChildrenOfObjects(db, objs, obj_schemas, target_schema,
                                DeepCastParams{.allow_removing_attrs = true,
                                               .allow_new_attrs = true}),
              IsOkAndHolds(UnorderedElementsAre(
                  EntityAttrTransitionIs(
                      IsEquivalentTo(Slice({objs[0], objs[2]})), "x",
                      IsEquivalentTo(DeepOpTest::CreateSlice<int>({1, 3})),
                      DataItem(schema::kInt32), DataItem(schema::kFloat32)),
                  EntityAttrTransitionIs(IsEquivalentTo(Slice({objs[1]})), "x",
                                         IsEquivalentTo(Slice({TextItem("2")})),
                                         DataItem(schema::kString),
                                         DataItem(schema::kFloat32)))));
}

TEST_P(DeepCastHelperDbTest,
       ForEachChildOfObjectsRejectsNonEntityTargetAndExtraOrMissingAttrs) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  DataSliceImpl objs = DataSliceImpl::AllocateEmptyObjects(3);
  AllocationId schema_alloc = AllocateExplicitSchemas(4);
  DataSliceImpl obj_schemas = Slice({DataItem(schema_alloc.ObjectByOffset(0)),
                                     DataItem(schema_alloc.ObjectByOffset(1)),
                                     DataItem(schema_alloc.ObjectByOffset(2))});
  auto target_schema = AllocateSchema();
  auto list_target = AllocateSchema();

  DeepOpTest::SetSchemaTriples(
      *db,
      {{obj_schemas[0], {{"x", DataItem(schema::kInt32)}}},
       {obj_schemas[1], {{"x", DataItem(schema::kString)}}},
       {obj_schemas[2],
        {{"x", DataItem(schema::kInt32)}, {"extra", DataItem(schema::kInt32)}}},
       {target_schema,
        {{"x", DataItem(schema::kFloat32)},
         {"missing_attr", DataItem(schema::kInt32)}}},
       {list_target,
        {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}}});

  EXPECT_THAT(ChildrenOfObjects(db, objs, obj_schemas, list_target),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot cast entity schemas")));
  EXPECT_THAT(
      ChildrenOfObjects(db, objs, obj_schemas, target_schema,
                        DeepCastParams{.allow_new_attrs = true}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("attribute 'extra' is missing in target schema")));
  EXPECT_THAT(
      ChildrenOfObjects(db, objs, obj_schemas, target_schema,
                        DeepCastParams{.allow_removing_attrs = true}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("attribute 'missing_attr' is missing in source")));
}

TEST_P(DeepCastHelperDbTest,
       ForEachChildOfObjectsSkipsAnnotationsAndRemovedAndRejectsPartial) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  DataSliceImpl objs = DataSliceImpl::AllocateEmptyObjects(3);
  AllocationId schema_alloc = AllocateExplicitSchemas(4);
  DataSliceImpl obj_schemas = Slice({DataItem(schema_alloc.ObjectByOffset(0)),
                                     DataItem(schema_alloc.ObjectByOffset(1)),
                                     DataItem(schema_alloc.ObjectByOffset(2))});
  auto target_schema = AllocateSchema();
  DataItem metadata_obj(AllocateSingleObject());

  DeepOpTest::SetDataTriples(
      *db, {{objs[0], {{"x", DataItem(1)}, {"partial", DataItem(7)}}},
            {objs[1], {{"x", DataItem(2)}, {"partial", DataItem(8)}}},
            {objs[2], {{"x", DataItem(3)}}}});
  DeepOpTest::SetSchemaTriples(
      *db, {{obj_schemas[0],
             {{"x", DataItem(schema::kInt32)},
              {"partial", DataItem(schema::kInt32)},
              {schema::kSchemaMetadataAttr, metadata_obj},
              {"removed", DataItem(schema::kInt32)}}},
            {obj_schemas[1],
             {{"x", DataItem(schema::kInt32)},
              {"partial", DataItem(schema::kInt32)}}},
            {obj_schemas[2], {{"x", DataItem(schema::kInt32)}}},
            {target_schema,
             {{"x", DataItem(schema::kFloat32)},
              {"partial", DataItem(schema::kInt64)}}}});
  ASSERT_OK(db->DelSchemaAttr(obj_schemas[0], "removed"));

  // Attribute 'partial' missing on objs[2] rejected when allow_new_attrs=false.
  EXPECT_THAT(
      ChildrenOfObjects(db, objs, obj_schemas, target_schema,
                        DeepCastParams{.allow_new_attrs = false}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("attribute 'partial' is missing in some source")));

  // With allow_new_attrs=true and allow_removing_attrs=false, schema metadata
  // and all-removed 'removed' attribute are silently skipped.
  EXPECT_THAT(ChildrenOfObjects(db, objs, obj_schemas, target_schema,
                                DeepCastParams{.allow_new_attrs = true}),
              IsOkAndHolds(UnorderedElementsAre(
                  EntityAttrTransitionIs(
                      IsEquivalentTo(objs), "x",
                      IsEquivalentTo(DeepOpTest::CreateSlice<int>({1, 2, 3})),
                      DataItem(schema::kInt32), DataItem(schema::kFloat32)),
                  EntityAttrTransitionIs(
                      IsEquivalentTo(Slice({objs[0], objs[1]})), "partial",
                      IsEquivalentTo(DeepOpTest::CreateSlice<int>({7, 8})),
                      DataItem(schema::kInt32), DataItem(schema::kInt64)))));
}

TEST_P(DeepCastHelperDbTest, ForEachChildOfObjectsEmpty) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto target_schema = AllocateSchema();
  EXPECT_THAT(ChildrenOfObjects(db, DataSliceImpl::CreateEmptyAndUnknownType(0),
                                DataSliceImpl::CreateEmptyAndUnknownType(0),
                                target_schema),
              IsOkAndHolds(IsEmpty()));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesDictAsEntity) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto dicts = AllocateEmptyDicts(2);
  auto entities = AllocateEmptyObjects(2);
  auto str_dict_schema = AllocateSchema();
  auto obj_dict_schema = AllocateSchema();
  auto none_dict_schema = AllocateSchema();
  auto int_dict_schema = AllocateSchema();
  auto target_schema = AllocateSchema();
  auto empty_entity_schema = AllocateSchema();

  ASSERT_OK(db->SetInDict(dicts[0], TextItem("x"), DataItem(10)));
  ASSERT_OK(db->SetInDict(dicts[0], DataItem(2), TextItem("ignored")));
  ASSERT_OK(db->SetInDict(dicts[1], TextItem("x"), DataItem(20)));
  SetSchemaTriples(
      *db, {{str_dict_schema,
             {{schema::kDictKeysSchemaAttr, DataItem(schema::kString)},
              {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}},
            {obj_dict_schema,
             {{schema::kDictKeysSchemaAttr, DataItem(schema::kObject)},
              {schema::kDictValuesSchemaAttr, DataItem(schema::kObject)}}},
            {none_dict_schema,
             {{schema::kDictKeysSchemaAttr, DataItem(schema::kNone)},
              {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}},
            {int_dict_schema,
             {{schema::kDictKeysSchemaAttr, DataItem(schema::kInt32)},
              {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}},
            {target_schema, {{"x", DataItem(schema::kFloat32)}}}});

  DeepCastParams params{.allow_dict_as_entity = true};

  // Populated STRING-keyed and OBJECT-keyed dicts (ignoring non-STRING keys).
  EXPECT_THAT(
      ChildrenOfEntities(db, db, dicts, str_dict_schema, target_schema, params),
      IsOkAndHolds(ElementsAre(EntityAttrTransitionIs(
          IsEquivalentTo(dicts), "x",
          IsEquivalentTo(CreateSlice<int>({10, 20})), DataItem(schema::kInt32),
          DataItem(schema::kFloat32)))));
  EXPECT_THAT(
      ChildrenOfEntities(db, db, dicts, obj_dict_schema, target_schema, params),
      IsOkAndHolds(ElementsAre(EntityAttrTransitionIs(
          IsEquivalentTo(dicts), "x",
          IsEquivalentTo(CreateSlice<int>({10, 20})), DataItem(schema::kObject),
          DataItem(schema::kFloat32)))));

  // NONE-keyed empty dicts are accepted.
  auto empty_dicts = AllocateEmptyDicts(2);
  EXPECT_THAT(ChildrenOfEntities(db, db, empty_dicts, none_dict_schema,
                                 target_schema, params),
              IsOkAndHolds(ElementsAre(EntityAttrTransitionIs(
                  IsEquivalentTo(empty_dicts), "x",
                  Property(&DataSliceImpl::present_count, 0),
                  DataItem(schema::kInt32), DataItem(schema::kFloat32)))));

  // Empty target entity schema accepts dicts (including dense big-alloc dicts
  // with stale non-dict allocation IDs) and empty slices, rejects non-dicts.
  EXPECT_THAT(ChildrenOfEntities(db, db, dicts, str_dict_schema,
                                 empty_entity_schema, params),
              IsOkAndHolds(IsEmpty()));
  auto big_dicts = DataSliceImpl::ObjectsFromAllocation(AllocateDicts(4), 4);
  AllocationIdSet stale_allocs = big_dicts.allocation_ids();
  stale_allocs.Insert(Allocate(4));
  DataSliceImpl dicts_with_stale_alloc = DataSliceImpl::CreateObjectsDataSlice(
      big_dicts.values<ObjectId>(), std::move(stale_allocs));
  EXPECT_THAT(ChildrenOfEntities(db, db, dicts_with_stale_alloc,
                                 str_dict_schema, empty_entity_schema, params),
              IsOkAndHolds(IsEmpty()));
  EXPECT_THAT(
      ChildrenOfEntities(db, db, DataSliceImpl::CreateEmptyAndUnknownType(0),
                         str_dict_schema, empty_entity_schema, params),
      IsOkAndHolds(IsEmpty()));
  EXPECT_THAT(ChildrenOfEntities(db, db, entities, str_dict_schema,
                                 empty_entity_schema, params),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("dicts expected")));

  // Empty dict slice performs static schema validation.
  EXPECT_THAT(
      ChildrenOfEntities(db, db, DataSliceImpl::CreateEmptyAndUnknownType(0),
                         str_dict_schema, target_schema, params),
      IsOkAndHolds(ElementsAre(EntityAttrTransitionIs(
          Property(&DataSliceImpl::size, 0), "x",
          Property(&DataSliceImpl::size, 0), DataItem(schema::kInt32),
          DataItem(schema::kFloat32)))));
  EXPECT_THAT(
      ChildrenOfEntities(db, db, DataSliceImpl::CreateEmptyAndUnknownType(0),
                         int_dict_schema, target_schema, params),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("dict keys schema must be STRING, OBJECT, or NONE")));
}

TEST_P(DeepCastHelperDbTest, IsDictAsEntity) {
  auto src_db = DataBagImpl::CreateEmptyDatabag();
  auto target_db = DataBagImpl::CreateEmptyDatabag();
  auto entity_schema = AllocateSchema();
  auto list_schema = AllocateSchema();
  auto dict_schema = AllocateSchema();
  // Same schema ID with different kinds in `src_db` vs `target_db`.
  auto shared_id = AllocateSchema();
  auto malformed_dict_schema = AllocateSchema();

  for (const auto& db : {src_db, target_db}) {
    DeepOpTest::SetSchemaTriples(
        *db, {{entity_schema, {{"x", DataItem(schema::kInt32)}}},
              {list_schema,
               {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}},
              {dict_schema,
               {{schema::kDictKeysSchemaAttr, DataItem(schema::kString)},
                {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}}});
  }
  DeepOpTest::SetSchemaTriples(
      *src_db, {{shared_id,
                 {{schema::kDictKeysSchemaAttr, DataItem(schema::kString)},
                  {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}},
                {malformed_dict_schema,
                 {{schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}}});
  DeepOpTest::SetSchemaTriples(
      *target_db, {{shared_id, {{"x", DataItem(schema::kInt32)}}}});

  ASSERT_OK(RunWithHelper(GetParam(), src_db, target_db,
                          DeepCastParams{.allow_dict_as_entity = false},
                          [&](DeepCastHelper& helper) {
                            EXPECT_THAT(helper.IsDictAsEntity(dict_schema,
                                                              entity_schema),
                                        IsOkAndHolds(false));
                            return absl::OkStatus();
                          }));

  ASSERT_OK(RunWithHelper(
      GetParam(), src_db, target_db,
      DeepCastParams{.allow_dict_as_entity = true},
      [&](DeepCastHelper& helper) {
        EXPECT_THAT(helper.IsDictAsEntity(dict_schema, entity_schema),
                    IsOkAndHolds(true));
        EXPECT_THAT(helper.IsDictAsEntity(shared_id, shared_id),
                    IsOkAndHolds(true));
        EXPECT_THAT(helper.IsDictAsEntity(dict_schema, dict_schema),
                    IsOkAndHolds(false));
        EXPECT_THAT(helper.IsDictAsEntity(dict_schema, list_schema),
                    IsOkAndHolds(false));
        EXPECT_THAT(
            helper.IsDictAsEntity(dict_schema, DataItem(schema::kObject)),
            IsOkAndHolds(false));
        EXPECT_THAT(helper.IsDictAsEntity(entity_schema, entity_schema),
                    IsOkAndHolds(false));
        EXPECT_THAT(helper.IsDictAsEntity(list_schema, entity_schema),
                    IsOkAndHolds(false));
        EXPECT_THAT(helper.IsDictAsEntity(malformed_dict_schema, entity_schema),
                    StatusIs(absl::StatusCode::kInvalidArgument,
                             HasSubstr("has unexpected attributes")));
        return absl::OkStatus();
      }));
}

TEST_P(DeepCastHelperTest, ForEachChildOfEntitiesToObject) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto empty_target_db = DataBagImpl::CreateEmptyDatabag();
  auto entities = AllocateEmptyObjects(2);
  auto lists = AllocateEmptyLists(2);
  auto unset_lists = AllocateEmptyLists(1);
  auto dicts = AllocateEmptyDicts(2);
  auto empty_dicts = AllocateEmptyDicts(1);
  auto entity_schema = AllocateSchema();
  auto empty_entity_schema = AllocateSchema();
  auto list_schema = AllocateSchema();
  auto dict_schema = AllocateSchema();

  SetDataTriples(*db,
                 {{entities[0], {{"x", DataItem(1)}, {"y", TextItem("a")}}},
                  {entities[1], {{"x", DataItem(2)}}}});
  ASSERT_OK(db->ExtendList(lists[0], CreateSlice<int>({10, 20})));
  ASSERT_OK(db->ExtendList(lists[1], CreateSlice<int>({30})));
  ASSERT_OK(db->SetInDict(dicts[0], TextItem("k1"), DataItem(5)));
  SetSchemaTriples(
      *db,
      {{entity_schema,
        {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kString)}}},
       {list_schema,
        {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}},
       {dict_schema,
        {{schema::kDictKeysSchemaAttr, DataItem(schema::kString)},
         {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}}});

  // Entity (populated, empty slice, and 0-attr schema).
  EXPECT_THAT(ChildrenOfEntities(db, empty_target_db, entities, entity_schema,
                                 DataItem(schema::kObject)),
              IsOkAndHolds(UnorderedElementsAre(
                  EntityAttrTransitionIs(
                      IsEquivalentTo(entities), "x",
                      IsEquivalentTo(CreateSlice<int>({1, 2})),
                      DataItem(schema::kInt32), DataItem(schema::kObject)),
                  EntityAttrTransitionIs(
                      IsEquivalentTo(entities), "y",
                      IsEquivalentTo(Slice({TextItem("a"), DataItem()})),
                      DataItem(schema::kString), DataItem(schema::kObject)))));
  EXPECT_THAT(ChildrenOfEntities(db, empty_target_db,
                                 DataSliceImpl::CreateEmptyAndUnknownType(0),
                                 entity_schema, DataItem(schema::kObject)),
              IsOkAndHolds(UnorderedElementsAre(
                  EntityAttrTransitionIs(Property(&DataSliceImpl::size, 0), "x",
                                         Property(&DataSliceImpl::size, 0),
                                         DataItem(schema::kInt32),
                                         DataItem(schema::kObject)),
                  EntityAttrTransitionIs(Property(&DataSliceImpl::size, 0), "y",
                                         Property(&DataSliceImpl::size, 0),
                                         DataItem(schema::kString),
                                         DataItem(schema::kObject)))));
  EXPECT_THAT(
      ChildrenOfEntities(db, empty_target_db, entities, empty_entity_schema,
                         DataItem(schema::kObject)),
      IsOkAndHolds(IsEmpty()));

  // List (populated and unset).
  EXPECT_THAT(
      ChildrenOfEntities(db, empty_target_db, lists, list_schema,
                         DataItem(schema::kObject)),
      IsOkAndHolds(ElementsAre(ListTransitionIs(
          IsEquivalentTo(lists), IsEquivalentTo(CreateSlice<int>({10, 20, 30})),
          Optional(_), DataItem(schema::kInt32), DataItem(schema::kObject)))));
  EXPECT_THAT(ChildrenOfEntities(db, empty_target_db, unset_lists, list_schema,
                                 DataItem(schema::kObject)),
              IsOkAndHolds(ElementsAre(ListTransitionIs(
                  Property(&DataSliceImpl::size, 0),
                  Property(&DataSliceImpl::size, 0), Eq(std::nullopt),
                  DataItem(schema::kInt32), DataItem(schema::kObject)))));

  // Dict (populated and empty).
  EXPECT_THAT(ChildrenOfEntities(db, empty_target_db, dicts, dict_schema,
                                 DataItem(schema::kObject)),
              IsOkAndHolds(ElementsAre(DictTransitionIs(
                  IsEquivalentTo(Slice({dicts[0]})),
                  IsEquivalentTo(Slice({TextItem("k1")})),
                  IsEquivalentTo(CreateSlice<int>({5})),
                  DataItem(schema::kString), DataItem(schema::kInt32),
                  DataItem(schema::kObject), DataItem(schema::kObject)))));
  EXPECT_THAT(
      ChildrenOfEntities(db, empty_target_db, empty_dicts, dict_schema,
                         DataItem(schema::kObject)),
      IsOkAndHolds(ElementsAre(DictTransitionIs(
          Property(&DataSliceImpl::size, 0), Property(&DataSliceImpl::size, 0),
          Property(&DataSliceImpl::size, 0), DataItem(schema::kString),
          DataItem(schema::kInt32), DataItem(schema::kObject),
          DataItem(schema::kObject)))));
}

TEST_P(DeepCastHelperDbTest, ForEachChildOfObjectsToObject) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto empty_target_db = DataBagImpl::CreateEmptyDatabag();
  DataSliceImpl objs = DataSliceImpl::AllocateEmptyObjects(3);
  AllocationId schema_alloc = AllocateExplicitSchemas(4);
  DataSliceImpl obj_schemas = Slice({DataItem(schema_alloc.ObjectByOffset(0)),
                                     DataItem(schema_alloc.ObjectByOffset(1)),
                                     DataItem(schema_alloc.ObjectByOffset(2))});
  DataItem metadata_obj(AllocateSingleObject());

  DeepOpTest::SetDataTriples(
      *db, {{objs[0], {{"x", DataItem(1)}}},
            {objs[1], {{"x", TextItem("2")}}},
            {objs[2], {{"x", DataItem(3)}, {"y", DataItem(9)}}}});
  DeepOpTest::SetSchemaTriples(
      *db,
      {{obj_schemas[0],
        {{"x", DataItem(schema::kInt32)},
         {schema::kSchemaMetadataAttr, metadata_obj},
         {"removed", DataItem(schema::kInt32)}}},
       {obj_schemas[1], {{"x", DataItem(schema::kString)}}},
       {obj_schemas[2],
        {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}}});
  ASSERT_OK(db->DelSchemaAttr(obj_schemas[0], "removed"));

  EXPECT_THAT(ChildrenOfObjects(db, objs, obj_schemas,
                                DataItem(schema::kObject), {}, empty_target_db),
              IsOkAndHolds(UnorderedElementsAre(
                  EntityAttrTransitionIs(
                      IsEquivalentTo(Slice({objs[0], objs[2]})), "x",
                      IsEquivalentTo(DeepOpTest::CreateSlice<int>({1, 3})),
                      DataItem(schema::kInt32), DataItem(schema::kObject)),
                  EntityAttrTransitionIs(IsEquivalentTo(Slice({objs[1]})), "x",
                                         IsEquivalentTo(Slice({TextItem("2")})),
                                         DataItem(schema::kString),
                                         DataItem(schema::kObject)),
                  EntityAttrTransitionIs(
                      IsEquivalentTo(Slice({objs[2]})), "y",
                      IsEquivalentTo(DeepOpTest::CreateSlice<int>({9})),
                      DataItem(schema::kInt32), DataItem(schema::kObject)))));

  EXPECT_THAT(ChildrenOfObjects(db, DataSliceImpl::CreateEmptyAndUnknownType(0),
                                DataSliceImpl::CreateEmptyAndUnknownType(0),
                                DataItem(schema::kObject), {}, empty_target_db),
              IsOkAndHolds(IsEmpty()));
}
}  // namespace
}  // namespace koladata::internal::deep_cast_internal
