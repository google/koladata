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
#include "koladata/data_bag.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_macros.h"
#include "absl/status/status_matchers.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/object_id.h"
#include "koladata/object_factories.h"
#include "koladata/test_utils.h"
#include "koladata/testing/matchers.h"

namespace koladata {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::koladata::testing::IsEquivalentTo;
using ::testing::ElementsAre;
using ::testing::ElementsAreArray;
using ::testing::HasSubstr;
using ::testing::MatchesRegex;

TEST(DataBagTest, Empty) {
  auto db = DataBag::Empty();
  EXPECT_FALSE(db->IsMutable());
  EXPECT_TRUE(db->IsEmpty());
  EXPECT_TRUE(db->GetImpl().IsFrozen());
}

TEST(DataBagTest, Fallbacks) {
  auto db = DataBag::EmptyMutable();
  EXPECT_TRUE(db->IsMutable());
  EXPECT_OK(db->GetMutableImpl());
  EXPECT_THAT(db->GetFallbacks(), ElementsAre());
  EXPECT_FALSE(db->GetImpl().IsFrozen());
  auto db_fb = DataBag::EmptyMutable();

  EXPECT_THAT(
      DataBag::ImmutableEmptyWithFallbacks({db, nullptr, db_fb}),
      StatusIs(absl::StatusCode::kInvalidArgument, HasSubstr("immutable")));

  db->UnsafeMakeImmutable();
  EXPECT_TRUE(db->GetImpl().IsFrozen());
  EXPECT_THAT(
      DataBag::ImmutableEmptyWithFallbacks({db, nullptr, db_fb}),
      StatusIs(absl::StatusCode::kInvalidArgument, HasSubstr("immutable")));

  db_fb->UnsafeMakeImmutable();
  ASSERT_OK_AND_ASSIGN(
      auto new_db, DataBag::ImmutableEmptyWithFallbacks({db, nullptr, db_fb}));

  EXPECT_THAT(new_db->GetFallbacks(), ElementsAre(db, db_fb));
  EXPECT_FALSE(new_db->IsMutable());
  EXPECT_TRUE(new_db->IsEmpty());
  EXPECT_THAT(
      new_db->GetMutableImpl(),
      StatusIs(absl::StatusCode::kInvalidArgument, HasSubstr("immutable")));
  EXPECT_TRUE(new_db->GetImpl().IsFrozen());
}

TEST(DataBagTest, CollectFlattenFallbacks) {
  auto db = DataBag::Empty();
  {
    FlattenFallbackFinder fbf(*db);
    EXPECT_THAT(fbf.GetFlattenFallbacks(), ElementsAre());
  }

  {
    auto db_fb = DataBag::Empty();
    auto new_db = DataBag::ImmutableEmptyWithFallbacks({db, db_fb}).value();
    FlattenFallbackFinder fbf(*new_db);
    EXPECT_THAT(fbf.GetFlattenFallbacks(),
                ElementsAre(&db->GetImpl(), &db_fb->GetImpl()));
  }

  {
    auto db_fb = DataBag::Empty();
    auto db_fb2 = DataBag::Empty();
    auto new_db =
        DataBag::ImmutableEmptyWithFallbacks({db, db_fb, db_fb2}).value();
    FlattenFallbackFinder fbf(*new_db);
    EXPECT_THAT(
        fbf.GetFlattenFallbacks(),
        ElementsAre(&db->GetImpl(), &db_fb->GetImpl(), &db_fb2->GetImpl()));
  }

  {  // chain of two
    auto db_fb2 = DataBag::Empty();
    auto db_fb = DataBag::ImmutableEmptyWithFallbacks({db_fb2}).value();
    auto new_db = DataBag::ImmutableEmptyWithFallbacks({db, db_fb}).value();
    FlattenFallbackFinder fbf(*new_db);
    EXPECT_THAT(
        fbf.GetFlattenFallbacks(),
        ElementsAre(&db->GetImpl(), &db_fb->GetImpl(), &db_fb2->GetImpl()));
  }

  {  // diamond
    auto db_fb3 = DataBag::Empty();
    auto db_fb = DataBag::ImmutableEmptyWithFallbacks({db_fb3}).value();
    auto db_fb2 = DataBag::ImmutableEmptyWithFallbacks({db_fb3}).value();
    auto new_db =
        DataBag::ImmutableEmptyWithFallbacks({db, db_fb, db_fb2}).value();
    FlattenFallbackFinder fbf(*new_db);
    EXPECT_THAT(fbf.GetFlattenFallbacks(),
                ElementsAre(&db->GetImpl(), &db_fb->GetImpl(),
                            &db_fb3->GetImpl(), &db_fb2->GetImpl()));
  }

  {  // exponential
    constexpr int kSteps = 1024;
    auto db = DataBag::Empty();
    auto db2 = DataBag::Empty();
    for (int i = 0; i < kSteps; ++i) {
      auto dbx = DataBag::ImmutableEmptyWithFallbacks({db, db2}).value();
      db2 = DataBag::ImmutableEmptyWithFallbacks({db2, db}).value();
      db = dbx;
    }
    FlattenFallbackFinder fbf(*db);
    EXPECT_EQ(fbf.GetFlattenFallbacks().size(), kSteps * 2);
  }
}

// Regression test for separate span storage in FlattenFallbackFinder.
TEST(DataBagTest, FlattenFallbackFinderCopiableAndMovable) {
  for (int size = 1; size < 10; ++size) {
    std::vector<DataBagPtr> dbs;
    std::vector<const internal::DataBagImpl*> db_impls;
    for (int i = 0; i < size; ++i) {
      dbs.push_back(DataBag::Empty());
      db_impls.push_back(&dbs.back()->GetImpl());
    }
    auto new_db = DataBag::ImmutableEmptyWithFallbacks(dbs).value();
    auto fake_db = DataBag::ImmutableEmptyWithFallbacks(
                       {DataBag::Empty(), DataBag::Empty()})
                       .value();

    auto test_fallbacks = [&](const FlattenFallbackFinder& f) {
      EXPECT_THAT(f.GetFlattenFallbacks(), ElementsAreArray(db_impls));
    };

    {
      SCOPED_TRACE("copy constructor/assignment");
      std::optional<FlattenFallbackFinder> prototype(*new_db);
      std::optional<FlattenFallbackFinder> f;
      f.emplace(*prototype);
      prototype.emplace(
          FlattenFallbackFinder(*fake_db));  // make sure nothing point to it.
      test_fallbacks(*f);
      FlattenFallbackFinder f2(*fake_db);
      f2 = *f;
      f.emplace(
          FlattenFallbackFinder(*fake_db));  // make sure nothing point to it.
      test_fallbacks(f2);
    }
    {
      SCOPED_TRACE("move constructor/assignment");
      std::optional<FlattenFallbackFinder> prototype(*new_db);
      std::optional<FlattenFallbackFinder> f;
      f.emplace(std::move(*prototype));
      prototype.emplace(
          FlattenFallbackFinder(*fake_db));  // make sure nothing point to it.
      test_fallbacks(*f);
      FlattenFallbackFinder f2(*fake_db);
      f2 = std::move(*f);
      f.emplace(
          FlattenFallbackFinder(*fake_db));  // make sure nothing point to it.
      test_fallbacks(f2);
    }
  }
}

TEST(DataBagTest, MergeInplace) {
  auto db_1 = DataBag::EmptyMutable();
  auto db_2 = DataBag::EmptyMutable();
  auto db_3 = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(
      auto ds_1, EntityCreator::FromAttrs(
                     db_1, {"a", "b"}, {test::DataItem(1), test::DataItem(2)}));
  auto ds_2 = ds_1.WithBag(db_2);
  auto ds_3 = ds_1.WithBag(db_3);
  ASSERT_OK(ds_2.SetAttr("a", test::DataItem(3)));
  ASSERT_OK(ds_3.SetAttr("b", test::DataItem("foo")));

  // Some of the MergeInplace calls below do partial modification before
  // failure, so we recreate it every time.
  auto recreate = [&db_1, &ds_1]() -> absl::Status {
    db_1 = DataBag::EmptyMutable();
    ds_1 = ds_1.WithBag(db_1);
    RETURN_IF_ERROR(ds_1.SetAttr("a", test::DataItem(1)));
    return ds_1.SetAttr("b", test::DataItem(2));
  };

  ASSERT_OK(recreate());
  EXPECT_THAT(db_1->MergeInplace(db_2, /*overwrite=*/false,
                                 /*allow_data_conflicts=*/false,
                                 /*allow_schema_conflicts=*/false),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("conflicting values")));

  ASSERT_OK(recreate());
  EXPECT_THAT(db_1->MergeInplace(db_2, /*overwrite=*/true,
                                 /*allow_data_conflicts=*/false,
                                 /*allow_schema_conflicts=*/false),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("conflicting values")));

  ASSERT_OK(recreate());
  ASSERT_OK(db_1->MergeInplace(db_2, /*overwrite=*/false,
                               /*allow_data_conflicts=*/true,
                               /*allow_schema_conflicts=*/false));
  EXPECT_THAT(ds_1.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(1, db_1))));

  ASSERT_OK(recreate());
  ASSERT_OK(db_1->MergeInplace(db_2, /*overwrite=*/true,
                               /*allow_data_conflicts=*/true,
                               /*allow_schema_conflicts=*/false));
  EXPECT_THAT(ds_1.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(3, db_1))));
  EXPECT_THAT(ds_1.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(2, db_1))));

  ASSERT_OK(recreate());
  EXPECT_THAT(db_1->MergeInplace(db_3, /*overwrite=*/false,
                                 /*allow_data_conflicts=*/false,
                                 /*allow_schema_conflicts=*/false),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("conflicting values")));

  ASSERT_OK(recreate());
  EXPECT_THAT(db_1->MergeInplace(db_3, /*overwrite=*/true,
                                 /*allow_data_conflicts=*/false,
                                 /*allow_schema_conflicts=*/false),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("conflicting values")));

  ASSERT_OK(recreate());
  EXPECT_THAT(db_1->MergeInplace(db_3, /*overwrite=*/false,
                                 /*allow_data_conflicts=*/true,
                                 /*allow_schema_conflicts=*/false),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("conflicting dict values")));

  ASSERT_OK(recreate());
  EXPECT_THAT(db_1->MergeInplace(db_3, /*overwrite=*/true,
                                 /*allow_data_conflicts=*/true,
                                 /*allow_schema_conflicts=*/false),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("conflicting dict values")));

  ASSERT_OK(recreate());
  ASSERT_OK(db_1->MergeInplace(db_3, /*overwrite=*/false,
                               /*allow_data_conflicts=*/true,
                               /*allow_schema_conflicts=*/true));
  EXPECT_THAT(ds_1.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(2, db_1))));

  ASSERT_OK(recreate());
  ASSERT_OK(db_1->MergeInplace(db_3, /*overwrite=*/true,
                               /*allow_data_conflicts=*/true,
                               /*allow_schema_conflicts=*/true));
  EXPECT_THAT(ds_1.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem("foo", db_1))));
  EXPECT_THAT(ds_1.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(1, db_1))));
}

TEST(DataBagTest, MergeInplaceIntoEmptyBagFromImmutable) {
  DataBagPtr src_mutable = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      DataSlice src_ds,
      EntityCreator::FromAttrs(src_mutable, {"a", "b"},
                               {test::DataItem(1), test::DataItem(2)}));
  DataBagPtr src_immutable = src_mutable->Freeze();

  DataBagPtr dst = DataBag::EmptyMutable();
  DataBagPtr empty_snapshot = dst->Freeze();
  ASSERT_OK(dst->MergeInplace(src_immutable, /*overwrite=*/false,
                              /*allow_data_conflicts=*/false,
                              /*allow_schema_conflicts=*/false));
  // Empty-target fast path forks `src_immutable`'s impl instead of copying it,
  // leaving `dst`'s own mutable layer pristine while non-empty via parent.
  EXPECT_TRUE(dst->GetImpl().IsPristine());
  EXPECT_FALSE(dst->IsEmpty());
  EXPECT_TRUE(empty_snapshot->IsEmpty());

  DataSlice dst_ds = src_ds.WithBag(dst);
  EXPECT_THAT(dst_ds.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(1, dst))));
  EXPECT_THAT(dst_ds.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(2, dst))));

  // Mutating `dst` afterward does not affect `src_immutable`.
  ASSERT_OK(dst_ds.SetAttr("a", test::DataItem(99)));
  EXPECT_THAT(dst_ds.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(99, dst))));
  EXPECT_THAT(src_ds.WithBag(src_immutable).GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(1, src_immutable))));

  // Merging an empty bag into an empty bag is a no-op; immutable target fails.
  DataBagPtr still_empty = DataBag::EmptyMutable();
  ASSERT_OK(still_empty->MergeInplace(DataBag::Empty(), /*overwrite=*/false,
                                      /*allow_data_conflicts=*/false,
                                      /*allow_schema_conflicts=*/false));
  EXPECT_TRUE(still_empty->IsEmpty());
  EXPECT_THAT(DataBag::Empty()->MergeInplace(DataBag::Empty(),
                                             /*overwrite=*/false,
                                             /*allow_data_conflicts=*/false,
                                             /*allow_schema_conflicts=*/false),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot modify/create item(s)")));
}

TEST(DataBagTest, MergeInplaceIntoEmptyBagFromImmutableWithFallbacks) {
  DataBagPtr fb_high_mutable = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      DataSlice ds,
      EntityCreator::FromAttrs(fb_high_mutable, {"a"}, {test::DataItem(1)}));
  DataBagPtr fb_high = fb_high_mutable->Freeze();

  DataBagPtr fb_low_mutable = DataBag::EmptyMutable();
  ASSERT_OK(ds.WithBag(fb_low_mutable).SetAttr("a", test::DataItem(10)));
  ASSERT_OK(ds.WithBag(fb_low_mutable).SetAttr("b", test::DataItem(20)));
  DataBagPtr fb_low = fb_low_mutable->Freeze();

  ASSERT_OK_AND_ASSIGN(DataBagPtr with_fallbacks,
                       DataBag::ImmutableEmptyWithFallbacks({fb_high, fb_low}));
  DataBagPtr dst = DataBag::EmptyMutable();
  ASSERT_OK(dst->MergeInplace(with_fallbacks, /*overwrite=*/false,
                              /*allow_data_conflicts=*/false,
                              /*allow_schema_conflicts=*/false));
  DataSlice dst_ds = ds.WithBag(dst);
  EXPECT_THAT(dst_ds.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(1, dst))));
  EXPECT_THAT(dst_ds.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(20, dst))));

  ASSERT_OK(dst_ds.SetAttr("b", test::DataItem(30)));
  EXPECT_THAT(dst_ds.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(30, dst))));
  EXPECT_THAT(ds.WithBag(fb_low).GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(20, fb_low))));
}

TEST(DataBagTest, MergeInplaceIntoEmptyBagFromImmutableSingleFallback) {
  DataBagPtr fb_mutable = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      DataSlice ds,
      EntityCreator::FromAttrs(fb_mutable, {"a"}, {test::DataItem(1)}));
  DataBagPtr fb = fb_mutable->Freeze();

  ASSERT_OK_AND_ASSIGN(DataBagPtr with_fallback,
                       DataBag::ImmutableEmptyWithFallbacks({fb}));
  DataBagPtr dst = DataBag::EmptyMutable();
  ASSERT_OK(dst->MergeInplace(with_fallback, /*overwrite=*/false,
                              /*allow_data_conflicts=*/false,
                              /*allow_schema_conflicts=*/false));
  // Single flat fallback hits the zero-copy fast path via freezing the
  // temporary merged impl in `DataBag::MergeInplace`.
  EXPECT_TRUE(dst->GetImpl().IsPristine());
  EXPECT_FALSE(dst->IsEmpty());

  DataSlice dst_ds = ds.WithBag(dst);
  EXPECT_THAT(dst_ds.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(1, dst))));
  ASSERT_OK(dst_ds.SetAttr("a", test::DataItem(99)));
  EXPECT_THAT(dst_ds.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(99, dst))));
  EXPECT_THAT(ds.WithBag(fb).GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(1, fb))));
}

TEST(DataBagTest, MergeInplaceIntoEmptyBagFlattensChainedSource) {
  DataBagPtr base = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      DataSlice ds, EntityCreator::FromAttrs(base, {"a"}, {test::DataItem(1)}));
  ASSERT_OK_AND_ASSIGN(DataBagPtr child, base->Fork());
  ASSERT_OK(ds.WithBag(child).SetAttr("b", test::DataItem(2)));
  DataBagPtr chained_immutable = child->Freeze();

  DataBagPtr dst = DataBag::EmptyMutable();
  ASSERT_OK(dst->MergeInplace(chained_immutable, /*overwrite=*/false,
                              /*allow_data_conflicts=*/false,
                              /*allow_schema_conflicts=*/false));
  // Chained source has a non-null `parent_data_bag_`, so it is flattened into
  // `dst` rather than extending the fork chain.
  EXPECT_FALSE(dst->GetImpl().IsPristine());
  EXPECT_THAT(ds.WithBag(dst).GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(1, dst))));
  EXPECT_THAT(ds.WithBag(dst).GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(2, dst))));
}

TEST(DataBagTest, GetBagIdRepr) {
  DataBagPtr db = DataBag::EmptyMutable();
  EXPECT_THAT(GetBagIdRepr(db), MatchesRegex(R"regex(\$[0-9a-f]{4})regex"));
}

TEST(DataBagTest, Fork) {
  auto db1 = DataBag::EmptyMutable();
  auto ds_a_db1 = test::DataItem(42, db1);
  ASSERT_OK_AND_ASSIGN(auto ds1,
                       EntityCreator::FromAttrs(db1, {"a"}, {ds_a_db1}));
  EXPECT_FALSE(db1->IsEmpty());
  EXPECT_FALSE(db1->GetImpl().IsFrozen());

  ASSERT_OK_AND_ASSIGN(auto db2, db1->Fork());
  auto ds2 = ds1.WithBag(db2);
  auto ds_a_db2 = test::DataItem(42, db2);
  EXPECT_THAT(ds1.GetAttr("a"), IsOkAndHolds(IsEquivalentTo(ds_a_db1)));
  EXPECT_THAT(ds2.GetAttr("a"), IsOkAndHolds(IsEquivalentTo(ds_a_db2)));

  auto ds_a1 = test::DataItem(43, db1);
  ASSERT_OK(ds1.SetAttr("a", ds_a1));
  EXPECT_THAT(ds1.GetAttr("a"), IsOkAndHolds(IsEquivalentTo(ds_a1)));
  EXPECT_THAT(ds2.GetAttr("a"), IsOkAndHolds(IsEquivalentTo(ds_a_db2)));

  auto ds_a2 = test::DataItem(44, db2);
  ASSERT_OK(ds2.SetAttr("a", ds_a2));
  EXPECT_THAT(ds1.GetAttr("a"), IsOkAndHolds(IsEquivalentTo(ds_a1)));
  EXPECT_THAT(ds2.GetAttr("a"), IsOkAndHolds(IsEquivalentTo(ds_a2)));
}

TEST(DataBagTest, Fork_Immutable) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto immutable_db, db->Fork(/*immutable=*/true));
  EXPECT_TRUE(db->IsEmpty());
  const internal::DataBagImpl* immutable_db_impl_ptr = &immutable_db->GetImpl();
  EXPECT_TRUE(immutable_db_impl_ptr->IsFrozen());

  // Check that forking an immutable DataBag doesn't change its DataBagImpl.
  {
    ASSERT_OK_AND_ASSIGN(auto forked_db, immutable_db->Fork(true));
    EXPECT_TRUE(forked_db->GetImpl().IsFrozen());
    EXPECT_EQ(immutable_db_impl_ptr, &immutable_db->GetImpl());
  }
  {
    ASSERT_OK_AND_ASSIGN(auto forked_db, immutable_db->Fork(false));
    EXPECT_FALSE(forked_db->GetImpl().IsFrozen());
    EXPECT_EQ(immutable_db_impl_ptr, &immutable_db->GetImpl());
  }
}

TEST(DataBagTest, Fork_Mutable) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto mutable_db, db->Fork(/*immutable=*/false));

  // Check that forking a mutable DataBag *does* change its DataBagImpl.
  {
    const internal::DataBagImpl* mutable_db_impl_ptr = &mutable_db->GetImpl();
    auto forked_db = mutable_db->Fork(true);
    EXPECT_EQ(mutable_db_impl_ptr, &mutable_db->GetImpl());
    // Forking a mutable DataBag is delayed until GetMutableImpl() is called.
    auto _ = mutable_db->GetMutableImpl();
    EXPECT_NE(mutable_db_impl_ptr, &mutable_db->GetImpl());
  }
  {
    const internal::DataBagImpl* mutable_db_impl_ptr = &mutable_db->GetImpl();
    auto forked_db = mutable_db->Fork(false);
    // Forking a mutable DataBag is delayed until GetMutableImpl() is called.
    EXPECT_EQ(mutable_db_impl_ptr, &mutable_db->GetImpl());
    auto _ = mutable_db->GetMutableImpl();
    EXPECT_NE(mutable_db_impl_ptr, &mutable_db->GetImpl());
  }
}

TEST(DataBagTest, MergeFallbacks) {
  auto fallback_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto ds1, EntityCreator::FromAttrs(fallback_db, {"a"},
                                         {test::DataItem(42, fallback_db)}));
  fallback_db->UnsafeMakeImmutable();
  ASSERT_OK_AND_ASSIGN(auto db,
                       DataBag::ImmutableEmptyWithFallbacks({fallback_db}));
  EXPECT_FALSE(db->IsEmpty());
  EXPECT_TRUE(db->GetImpl().IsFrozen());
  auto ds2 = ds1.WithBag(db);

  const internal::DataBagImpl* db_impl = &db->GetImpl();

  ASSERT_OK_AND_ASSIGN(auto db_merged, db->MergeFallbacks());

  // Check that `db` is not forked.
  EXPECT_EQ(&db->GetImpl(), db_impl);

  // Check that the merged DataBag has the same data as the original one,
  // but no fallbacks.
  auto ds1_merged = ds1.WithBag(db_merged);
  EXPECT_THAT(ds1_merged.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42, db_merged))));
  ASSERT_EQ(db_merged->GetFallbacks().size(), 0);

  // Check that modifications to the merged DataBag don't affect the original.
  ASSERT_OK(ds1_merged.SetAttr("a", test::DataItem(43, db_merged)));
  EXPECT_THAT(ds2.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42, db))));
}

TEST(DataBagTest, Fork_Mutability) {
  {
    auto db1 = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto db2, db1->Fork());
    EXPECT_TRUE(db2->IsMutable());
  }
  {
    auto db1 = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto db2, db1->Fork(/*immutable=*/true));
    EXPECT_FALSE(db2->IsMutable());
  }
  {
    auto db1 = DataBag::Empty();
    ASSERT_OK_AND_ASSIGN(auto db2, db1->Fork());
    EXPECT_TRUE(db2->IsMutable());
  }
  {
    auto db1 = DataBag::Empty();
    ASSERT_OK_AND_ASSIGN(auto db2, db1->Fork(/*immutable=*/true));
    EXPECT_FALSE(db2->IsMutable());
  }
}

TEST(DataBagTest, UnsafeMakeImmutable) {
  DataBag db1;
  EXPECT_TRUE(db1.IsMutable());
  db1.UnsafeMakeImmutable();
  EXPECT_FALSE(db1.IsMutable());
}

TEST(DataBagTest, DeepFallbackChainNoStackOverflow) {
  auto db = DataBag::Empty();
  for (int i = 0; i < 1000'000; ++i) {
    ASSERT_OK_AND_ASSIGN(db, DataBag::ImmutableEmptyWithFallbacks({db}));
  }
}

TEST(DataBagTest, FreezeWithFallbacks_ImmutableFallbacks) {
  //     db5
  //    /  \
  //   db4  db3
  //   /  \
  // db1  db2
  auto db1 = DataBag::Empty();
  auto db2 = DataBag::Empty();
  auto db3 = DataBag::Empty();
  ASSERT_OK_AND_ASSIGN(auto db4,
                       DataBag::ImmutableEmptyWithFallbacks({db1, db2}));
  ASSERT_OK_AND_ASSIGN(auto db5,
                       DataBag::ImmutableEmptyWithFallbacks({db4, db3}));
  auto frozen_db5 = db5->Freeze();
  EXPECT_EQ(frozen_db5, db5);
  EXPECT_THAT(frozen_db5->GetFallbacks(), ::testing::SizeIs(2));
}

struct TestMetadata {
  int x;
};

TEST(DataBagTest, MetadataCache) {
  auto db = DataBag::EmptyMutable();
  internal::ObjectId id1 = internal::AllocateSingleObject();
  internal::ObjectId id2 = internal::AllocateSingleObject();

  // In case of mutable data bag there is no cache
  EXPECT_EQ(db->SetCachedMetadata(id1, TestMetadata{1})->x, 1);
  EXPECT_EQ(db->GetCachedMetadataOrNull<TestMetadata>(id1), nullptr);
  EXPECT_EQ(db->GetCachedMetadataOrNull<TestMetadata>(id2), nullptr);

  db = db->Freeze();

  std::shared_ptr<const TestMetadata> data1 =
      db->SetCachedMetadata(id1, TestMetadata{3});
  EXPECT_EQ(db->GetCachedMetadataOrNull<TestMetadata>(id2), nullptr);
  std::shared_ptr<const TestMetadata> data2 =
      db->SetCachedMetadata(id2, TestMetadata{4});
  std::shared_ptr<const int> int1 = db->SetCachedMetadata(id1, 7);

  std::shared_ptr<const TestMetadata> data1b =
      db->SetCachedMetadata(id1, TestMetadata{5});
  std::shared_ptr<const TestMetadata> data2b =
      db->SetCachedMetadata(id2, TestMetadata{6});

  EXPECT_EQ(data1->x, 3);
  EXPECT_EQ(data2->x, 4);
  EXPECT_EQ(data1b, data1);
  EXPECT_EQ(data2b, data2);
  EXPECT_EQ(*int1, 7);

  EXPECT_EQ(db->GetCachedMetadataOrNull<TestMetadata>(id1), data1);
  EXPECT_EQ(db->GetCachedMetadataOrNull<TestMetadata>(id2), data2);
  EXPECT_EQ(db->GetCachedMetadataOrNull<int>(id1), int1);
}

TEST(DataBagTest, IsEmpty_DeepFallbackChain) {
  // Test that IsEmpty() does not crash with stack overflow when checking a
  // very deep fallback chain.
  auto db = DataBag::Empty();
  for (int i = 0; i < 150000; ++i) {
    ASSERT_OK_AND_ASSIGN(db, DataBag::ImmutableEmptyWithFallbacks({db}));
  }
  EXPECT_TRUE(db->IsEmpty());
}

TEST(DataBagTest, GetApproxByteSize) {
  auto db = DataBag::EmptyMutable();
  int64_t empty_size = db->GetApproxByteSize();
  EXPECT_GE(empty_size, 0);

  ASSERT_OK_AND_ASSIGN(
      auto ds, EntityCreator::FromAttrs(db, {"a"}, {test::DataItem(1)}));
  int64_t populated_size = db->GetApproxByteSize();
  EXPECT_GT(populated_size, empty_size);

  db->UnsafeMakeImmutable();
  auto db2 = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto ds2, EntityCreator::FromAttrs(db2, {"b"}, {test::DataItem(2)}));
  db2->UnsafeMakeImmutable();

  ASSERT_OK_AND_ASSIGN(
      auto combined_db,
      DataBag::ImmutableEmptyWithFallbacks({db, db2}));
  EXPECT_EQ(combined_db->GetApproxByteSize(),
            db->GetApproxByteSize() + db2->GetApproxByteSize());
}

TEST(DataBagTest, ImmutableCompactWithFallbacks) {
  {
    SCOPED_TRACE("rejects mutable fallback");
    auto mut_db = DataBag::EmptyMutable();
    EXPECT_THAT(
        DataBag::ImmutableCompactWithFallbacks({mut_db}),
        StatusIs(absl::StatusCode::kInvalidArgument, HasSubstr("immutable")));
  }

  {
    SCOPED_TRACE("empty and null fallbacks");
    ASSERT_OK_AND_ASSIGN(
        auto empty_db,
        DataBag::ImmutableCompactWithFallbacks({nullptr, DataBag::Empty()}));
    EXPECT_FALSE(empty_db->IsMutable());
    EXPECT_TRUE(empty_db->IsEmpty());
    EXPECT_THAT(empty_db->GetFallbacks(), ElementsAre());
  }

  {
    SCOPED_TRACE(
        "repeated head updates stay logarithmic and preserve priority");
    constexpr int kSteps = 128;
    auto shared_mut = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto shared_obj,
        EntityCreator::FromAttrs(shared_mut, {"val"}, {test::DataItem(-1)}));
    shared_mut->UnsafeMakeImmutable();

    DataBagPtr acc = shared_mut;
    std::vector<DataSlice> step_items;
    for (int step = 0; step < kSteps; ++step) {
      auto delta = DataBag::EmptyMutable();
      // Vary delta sizes (alternating small and larger deltas) and overwrite
      // shared_obj.val so priority order is exercised.
      ASSERT_OK(shared_obj.WithBag(delta).SetAttr("val", test::DataItem(step)));
      const int extra = (step % 2 == 0) ? 1 : 8;
      for (int j = 0; j < extra; ++j) {
        ASSERT_OK_AND_ASSIGN(
            auto item,
            EntityCreator::FromAttrs(delta, {"step"}, {test::DataItem(step)}));
        if (j == 0) {
          step_items.push_back(item.WithBag(nullptr));
        }
      }
      delta->UnsafeMakeImmutable();
      // `updated(acc, delta)` puts `delta` at higher priority (`{delta, acc}`).
      ASSERT_OK_AND_ASSIGN(
          acc, DataBag::ImmutableCompactWithFallbacks({delta, acc},
                                                      /*compact_tail=*/false));
      FlattenFallbackFinder fbf(*acc);
      EXPECT_LE(fbf.GetFlattenFallbacks().size(), 12);
    }
    EXPECT_THAT(shared_obj.WithBag(acc).GetAttr("val"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(kSteps - 1, acc))));
    for (int step = 0; step < kSteps; ++step) {
      EXPECT_THAT(step_items[step].WithBag(acc).GetAttr("step"),
                  IsOkAndHolds(IsEquivalentTo(test::DataItem(step, acc))));
    }
  }

  {
    SCOPED_TRACE(
        "repeated tail enrichments stay logarithmic and preserve priority");
    constexpr int kSteps = 128;
    auto shared_mut = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto shared_obj,
        EntityCreator::FromAttrs(shared_mut, {"val"}, {test::DataItem(0)}));
    shared_mut->UnsafeMakeImmutable();

    DataBagPtr acc = shared_mut;
    std::vector<DataSlice> step_items;
    for (int step = 1; step <= kSteps; ++step) {
      auto delta = DataBag::EmptyMutable();
      ASSERT_OK(shared_obj.WithBag(delta).SetAttr("val", test::DataItem(step)));
      ASSERT_OK_AND_ASSIGN(
          auto item,
          EntityCreator::FromAttrs(delta, {"step"}, {test::DataItem(step)}));
      step_items.push_back(item.WithBag(nullptr));
      delta->UnsafeMakeImmutable();
      // `enriched(acc, delta)` puts `acc` at higher priority (`{acc, delta}`).
      ASSERT_OK_AND_ASSIGN(
          acc, DataBag::ImmutableCompactWithFallbacks({acc, delta},
                                                      /*compact_tail=*/true));
      FlattenFallbackFinder fbf(*acc);
      EXPECT_LE(fbf.GetFlattenFallbacks().size(), 12);
    }
    EXPECT_THAT(shared_obj.WithBag(acc).GetAttr("val"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(0, acc))));
    for (int step = 1; step <= kSteps; ++step) {
      EXPECT_THAT(step_items[step - 1].WithBag(acc).GetAttr("step"),
                  IsOkAndHolds(IsEquivalentTo(test::DataItem(step, acc))));
    }
  }

  {
    SCOPED_TRACE("large base bag is not copied by small deltas");
    auto base_db = DataBag::EmptyMutable();
    DataSlice first_base_obj;
    for (int i = 0; i < 100; ++i) {
      ASSERT_OK_AND_ASSIGN(
          auto obj,
          EntityCreator::FromAttrs(base_db, {"v"}, {test::DataItem(7)}));
      if (i == 0) {
        first_base_obj = obj.WithBag(nullptr);
      }
    }
    base_db->UnsafeMakeImmutable();

    DataBagPtr acc = base_db;
    for (int step = 0; step < 10; ++step) {
      auto delta = DataBag::EmptyMutable();
      ASSERT_OK_AND_ASSIGN(
          auto item,
          EntityCreator::FromAttrs(delta, {"s"}, {test::DataItem(step)}));
      (void)item;
      delta->UnsafeMakeImmutable();
      ASSERT_OK_AND_ASSIGN(
          acc, DataBag::ImmutableCompactWithFallbacks({delta, acc},
                                                      /*compact_tail=*/false));
    }
    // `base_db` (~200 triples) >> 10 small deltas, so `base_db` stays
    // untouched as the lowest-priority leaf without copying.
    ASSERT_FALSE(acc->GetFallbacks().empty());
    EXPECT_EQ(acc->GetFallbacks().back().get(), base_db.get());
    EXPECT_THAT(first_base_obj.WithBag(acc).GetAttr("v"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(7, acc))));
  }

  {
    SCOPED_TRACE("partial overwrites do not re-merge base tier every step");
    auto base_db = DataBag::EmptyMutable();
    std::vector<DataSlice> objs;
    for (int i = 0; i < 15; ++i) {
      ASSERT_OK_AND_ASSIGN(
          auto obj,
          EntityCreator::FromAttrs(base_db, {"val"}, {test::DataItem(0)}));
      objs.push_back(obj.WithBag(nullptr));
    }
    base_db->UnsafeMakeImmutable();

    DataBagPtr acc = base_db;
    const internal::DataBagImpl* oldest_tier_impl = &base_db->GetImpl();
    int oldest_tier_merges = 0;
    for (int step = 1; step <= 32; ++step) {
      auto delta = DataBag::EmptyMutable();
      for (int i = 0; i < 10; ++i) {
        ASSERT_OK(objs[i].WithBag(delta).SetAttr("val", test::DataItem(step)));
      }
      delta->UnsafeMakeImmutable();
      ASSERT_OK_AND_ASSIGN(
          acc, DataBag::ImmutableCompactWithFallbacks({delta, acc},
                                                      /*compact_tail=*/false));
      const internal::DataBagImpl* cur_oldest =
          acc->GetFallbacks().empty() ? &acc->GetImpl()
                                      : &acc->GetFallbacks().back()->GetImpl();
      if (cur_oldest != oldest_tier_impl) {
        ++oldest_tier_merges;
        oldest_tier_impl = cur_oldest;
      }
    }
    // Cumulative tier weights grow logarithmically instead of resetting to 15
    // after deduplicating the 10 overwritten items on each step.
    EXPECT_LE(oldest_tier_merges, 6);
    for (int i = 0; i < 10; ++i) {
      EXPECT_THAT(objs[i].WithBag(acc).GetAttr("val"),
                  IsOkAndHolds(IsEquivalentTo(test::DataItem(32, acc))));
    }
    for (int i = 10; i < 15; ++i) {
      EXPECT_THAT(objs[i].WithBag(acc).GetAttr("val"),
                  IsOkAndHolds(IsEquivalentTo(test::DataItem(0, acc))));
    }
  }

  {
    SCOPED_TRACE("diamond DAG of merged bags saturates int64 weight safely");
    auto a = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto obj_a, EntityCreator::FromAttrs(a, {"v"}, {test::DataItem(1)}));
    a->UnsafeMakeImmutable();
    auto c = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto obj_c, EntityCreator::FromAttrs(c, {"v"}, {test::DataItem(2)}));
    c->UnsafeMakeImmutable();

    DataBagPtr db_a = a;
    DataBagPtr db_c = c;
    for (int step = 0; step < 70; ++step) {
      ASSERT_OK_AND_ASSIGN(
          auto next_a, DataBag::ImmutableCompactWithFallbacks({db_a, db_c}));
      ASSERT_OK_AND_ASSIGN(
          auto next_c, DataBag::ImmutableCompactWithFallbacks({db_c, db_a}));
      db_a = std::move(next_a);
      db_c = std::move(next_c);
    }
    EXPECT_THAT(obj_a.WithBag(db_a).GetAttr("v"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(1, db_a))));
    EXPECT_THAT(obj_c.WithBag(db_a).GetAttr("v"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(2, db_a))));
  }
}

}  // namespace
}  // namespace koladata
