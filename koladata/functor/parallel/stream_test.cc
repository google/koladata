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
#include "koladata/functor/parallel/stream.h"

#include <cstddef>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/cleanup/cleanup.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/strings/str_cat.h"
#include "absl/synchronization/notification.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/testing/matchers.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_value.h"
#include "koladata/functor/parallel/executor.h"
#include "koladata/functor/parallel/get_default_executor.h"

namespace koladata::functor::parallel {
namespace {

using ::absl_testing::IsOk;
using ::absl_testing::StatusIs;
using ::arolla::GetNothingQType;
using ::arolla::GetQType;
using ::arolla::QTypePtr;
using ::arolla::TypedRef;
using ::arolla::testing::QValueWith;
using ::testing::ElementsAre;
using ::testing::IsEmpty;
using ::testing::Pointee;
using ::testing::UnorderedElementsAre;

TEST(StreamTest, Basic) {
  constexpr int kItemCount = 1000;
  auto [stream, writer] = MakeStream(GetQType<int>());
  ASSERT_NE(stream, nullptr);
  ASSERT_NE(writer, nullptr);
  EXPECT_EQ(stream->value_qtype(), GetQType<int>());
  EXPECT_EQ(writer->value_qtype(), GetQType<int>());
  {
    for (int i = 0; i < kItemCount; ++i) {
      writer->Write(TypedRef::FromValue(i));
    }
    std::move(*writer).Close();
  }
  {
    auto reader = stream->MakeReader();
    ASSERT_NE(reader, nullptr);
    for (int i = 0; i < kItemCount; ++i) {
      EXPECT_THAT(reader->TryRead().item(), Pointee(QValueWith<int>(i)));
    }
    EXPECT_THAT(reader->TryRead().close_status(), Pointee(IsOk()));
  }
}

TEST(StreamTest, Uuid) {
  auto [stream1, writer1] = MakeStream(GetQType<int>());
  auto [stream2, writer2] = MakeStream(GetQType<int>());
  // The uuid is generated lazily, but stays the same across calls.
  const auto uuid1 = stream1->uuid();
  EXPECT_EQ(stream1->uuid(), uuid1);
  EXPECT_NE(stream2->uuid(), uuid1);
}

TEST(StreamTest, Empty) {
  auto [stream, writer] = MakeStream(GetQType<int>(), /*initial_capacity=*/0);
  ASSERT_NE(stream, nullptr);
  ASSERT_NE(writer, nullptr);
  EXPECT_EQ(stream->value_qtype(), GetQType<int>());
  EXPECT_EQ(writer->value_qtype(), GetQType<int>());
  std::move(*writer).Close();
  {
    auto reader = stream->MakeReader();
    ASSERT_NE(reader, nullptr);
    ASSERT_THAT(reader->TryRead().close_status(), Pointee(IsOk()));
  }
}

TEST(StreamTest, StreamOfNothing) {
  auto [stream, writer] = MakeStream(GetNothingQType());
  ASSERT_NE(stream, nullptr);
  ASSERT_NE(writer, nullptr);
  EXPECT_EQ(stream->value_qtype(), GetNothingQType());
  EXPECT_EQ(writer->value_qtype(), GetNothingQType());
  std::move(*writer).Close();
  {
    auto reader = stream->MakeReader();
    ASSERT_NE(reader, nullptr);
    EXPECT_THAT(reader->TryRead().close_status(), Pointee(IsOk()));
  }
}

TEST(StreamTest, BasicWithNonTrivialType) {
  auto [stream, writer] = MakeStream(GetQType<std::string>());
  EXPECT_EQ(stream->value_qtype(), GetQType<std::string>());
  EXPECT_EQ(writer->value_qtype(), GetQType<std::string>());
  {
    for (int i = 0; i < 10; ++i) {
      writer->Write(TypedRef::FromValue(absl::StrCat(i)));
    }
    std::move(*writer).Close();
  }
  {
    auto reader = stream->MakeReader();
    for (int i = 0; i < 10; ++i) {
      EXPECT_THAT(reader->TryRead().item(),
                  Pointee(QValueWith<std::string>(absl::StrCat(i))));
    }
    EXPECT_THAT(reader->TryRead().close_status(), Pointee(IsOk()));
  }
}

TEST(StreamTest, NonTrivialTypeVariousSizes) {
  auto make_value = [](int i) {
    return absl::StrCat("a string that does not fit into SSO: ", i);
  };
  for (size_t initial_capacity : {0, 1, 3, 100}) {
    for (int item_count : {0, 1, 2, 3, 4, 5, 8, 9, 17, 100, 1000}) {
      SCOPED_TRACE(absl::StrCat("initial_capacity=", initial_capacity,
                                ", item_count=", item_count));
      auto [stream, writer] =
          MakeStream(GetQType<std::string>(), initial_capacity);
      for (int i = 0; i < item_count; ++i) {
        writer->Write(TypedRef::FromValue(make_value(i)));
      }
      std::move(*writer).Close();
      auto reader = stream->MakeReader();
      for (int i = 0; i < item_count; ++i) {
        EXPECT_THAT(reader->TryRead().item(),
                    Pointee(QValueWith<std::string>(make_value(i))));
      }
      EXPECT_THAT(reader->TryRead().close_status(), Pointee(IsOk()));
    }
  }
}

TEST(StreamTest, TryCloseAfterClose) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  writer->TryClose(absl::InvalidArgumentError("Boom!"));
  writer->TryClose(absl::InvalidArgumentError("Kaboom!"));
  {
    auto reader = stream->MakeReader();
    EXPECT_THAT(reader->TryRead().close_status(),
                Pointee(StatusIs(absl::StatusCode::kInvalidArgument, "Boom!")));
  }
}

TEST(StreamTest, TryWriteAfterClose) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  ASSERT_TRUE(writer->TryWrite(TypedRef::FromValue(1)));
  writer->TryClose(absl::InvalidArgumentError("Boom!"));
  ASSERT_FALSE(writer->TryWrite(TypedRef::FromValue(2)));
  {
    auto reader = stream->MakeReader();
    EXPECT_THAT(reader->TryRead().item(), Pointee(QValueWith<int>(1)));
    EXPECT_THAT(reader->TryRead().close_status(),
                Pointee(StatusIs(absl::StatusCode::kInvalidArgument, "Boom!")));
  }
}

TEST(StreamTest, Subscription) {
  auto [stream, writer] = MakeStream(GetQType<int>(), 10);
  auto reader = stream->MakeReader();
  {
    ASSERT_TRUE(reader->TryRead().empty());
  }
  {
    bool callback_done = false;
    reader->SubscribeOnce([&callback_done] { callback_done = true; });
    ASSERT_FALSE(callback_done);
    writer->Write(TypedRef::FromValue(1));
    ASSERT_TRUE(callback_done);
  }
  {
    bool callback_done = false;
    reader->SubscribeOnce([&callback_done] { callback_done = true; });
    ASSERT_TRUE(callback_done);
  }
  {
    ASSERT_FALSE(reader->TryRead().empty());
  }
  {
    bool callback_done = false;
    reader->SubscribeOnce([&callback_done] { callback_done = true; });
    ASSERT_FALSE(callback_done);
    std::move(*writer).Close();
    ASSERT_TRUE(callback_done);
  }
  {
    bool callback_done = false;
    reader->SubscribeOnce([&callback_done] { callback_done = true; });
    ASSERT_TRUE(callback_done);
  }
}

TEST(StreamTest, SubscriptionCallbackTriggeredOnStreamWriterDestructor) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  auto reader = stream->MakeReader();
  bool callback_done = false;
  reader->SubscribeOnce([&callback_done] { callback_done = true; });
  ASSERT_FALSE(callback_done);
  writer.reset();
  ASSERT_TRUE(callback_done);
}

TEST(StreamTest, NoCallbackAfterReaderDestruction) {
  {
    auto [stream, writer] = MakeStream(GetQType<int>());
    auto reader = stream->MakeReader();
    auto token = std::make_shared<int>(0);
    std::weak_ptr<int> weak_token = token;
    reader->SubscribeOnce([token = std::move(token)] {
      FAIL() << "callback must not be triggered";
    });
    ASSERT_FALSE(weak_token.expired());
    reader.reset();
    EXPECT_TRUE(weak_token.expired());
    std::move(*writer).Close();
  }
  {
    auto [stream, writer] = MakeStream(GetQType<int>());
    auto reader = stream->MakeReader();
    int callback_count = 0;
    reader->SubscribeOnce([&callback_count] { ++callback_count; });
    writer->Write(TypedRef::FromValue(1));
    ASSERT_EQ(callback_count, 1);
    ASSERT_NE(reader->TryRead().item(), nullptr);
    auto token = std::make_shared<int>(0);
    std::weak_ptr<int> weak_token = token;
    reader->SubscribeOnce([token = std::move(token)] {
      FAIL() << "callback must not be triggered";
    });
    ASSERT_FALSE(weak_token.expired());
    reader.reset();
    EXPECT_TRUE(weak_token.expired());
  }
}

TEST(StreamTest, MultipleSubscriptionsOnSameReader) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  auto reader = stream->MakeReader();
  std::vector<int> calls;
  reader->SubscribeOnce([&calls] { calls.push_back(0); });
  reader->SubscribeOnce([&calls] { calls.push_back(1); });
  EXPECT_THAT(calls, IsEmpty());
  std::move(*writer).Close();
  EXPECT_THAT(calls, UnorderedElementsAre(0, 1));
}

TEST(StreamTest, ResubscribeAfterNotification) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  auto reader = stream->MakeReader();
  int callback_count = 0;
  reader->SubscribeOnce([&callback_count] { ++callback_count; });
  writer->Write(TypedRef::FromValue(1));
  EXPECT_EQ(callback_count, 1);
  ASSERT_FALSE(reader->TryRead().empty());
  reader->SubscribeOnce([&callback_count] { ++callback_count; });
  EXPECT_EQ(callback_count, 1);
  std::move(*writer).Close();
  EXPECT_EQ(callback_count, 2);
}

TEST(StreamTest, ResubscribeFromCallback) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  auto reader_a = stream->MakeReader();
  auto reader_b = stream->MakeReader();
  int a_count = 0;
  int a_resubscribed_count = 0;
  int b_count = 0;
  reader_a->SubscribeOnce([&] {
    ++a_count;
    ASSERT_FALSE(reader_a->TryRead().empty());
    reader_a->SubscribeOnce([&] { ++a_resubscribed_count; });
  });
  reader_b->SubscribeOnce([&] { ++b_count; });
  writer->Write(TypedRef::FromValue(1));
  EXPECT_EQ(a_count, 1);
  EXPECT_EQ(a_resubscribed_count, 0);
  EXPECT_EQ(b_count, 1);
  writer->Write(TypedRef::FromValue(2));
  EXPECT_EQ(a_count, 1);
  EXPECT_EQ(a_resubscribed_count, 1);
  EXPECT_EQ(b_count, 1);
}

TEST(StreamTest, DestroyReaderFromAnotherReaderCallback) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  auto reader_a = stream->MakeReader();
  auto reader_b = stream->MakeReader();
  auto reader_c = stream->MakeReader();
  auto token = std::make_shared<int>(0);
  std::weak_ptr<int> weak_token = token;
  reader_a->SubscribeOnce([token] {});
  reader_b->SubscribeOnce(
      [cleanup = absl::Cleanup([&reader_a, &reader_b, &reader_c] {
         reader_a.reset();
         reader_b.reset();
         reader_c.reset();
       })] {});
  reader_c->SubscribeOnce([token] {});
  token.reset();
  writer->Write(TypedRef::FromValue(1));
  EXPECT_EQ(reader_a, nullptr);
  EXPECT_EQ(reader_b, nullptr);
  EXPECT_EQ(reader_c, nullptr);
  EXPECT_TRUE(weak_token.expired());
}

TEST(StreamTest, CallbackDestructorDestroysAnotherReader) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  auto reader_a = stream->MakeReader();
  auto reader_b = stream->MakeReader();
  auto reader_c = stream->MakeReader();
  auto token = std::make_shared<int>(0);
  std::weak_ptr<int> weak_token = token;
  reader_a->SubscribeOnce([token] {});
  reader_b->SubscribeOnce([cleanup = absl::Cleanup([&reader_a, &reader_c] {
                             reader_a.reset();
                             reader_c.reset();
                           })] {});
  reader_c->SubscribeOnce([token] {});
  token.reset();
  reader_b.reset();  // Must not deadlock.
  EXPECT_EQ(reader_a, nullptr);
  EXPECT_EQ(reader_c, nullptr);
  EXPECT_TRUE(weak_token.expired());
}

TEST(StreamTest, CloseWithError) {
  auto [stream, writer] = MakeStream(GetQType<int>(), 10);
  auto reader = stream->MakeReader();
  std::move(*writer).Close(absl::InvalidArgumentError("Boom!"));
  ASSERT_THAT(reader->TryRead().close_status(),
              Pointee(StatusIs(absl::StatusCode::kInvalidArgument, "Boom!")));
}

TEST(StreamTest, OrphanStreamWriter) {
  {
    auto [stream, writer] = MakeStream(GetQType<int>());
    ASSERT_FALSE(writer->Orphaned());
    writer->Write(TypedRef::FromValue(0));
    ASSERT_TRUE(writer->TryWrite(TypedRef::FromValue(1)));
    stream.reset();
    ASSERT_TRUE(writer->Orphaned());
    writer->Write(TypedRef::FromValue(2));
    ASSERT_FALSE(writer->TryWrite(TypedRef::FromValue(3)));
    std::move(*writer).Close();
    // No crash.
  }
  {
    auto [stream, writer] = MakeStream(GetQType<int>());
    ASSERT_FALSE(writer->Orphaned());
    writer->TryClose(absl::OkStatus());
    ASSERT_TRUE(writer->Orphaned());
  }
}

TEST(StreamTest, OrphanedStreamWriterDestructor) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  ASSERT_FALSE(writer->Orphaned());
  stream.reset();
  ASSERT_TRUE(writer->Orphaned());
  writer.reset();  // No crash.
}

TEST(StreamTest, StreamWriterCloseInDestructor) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  writer.reset();
  ASSERT_THAT(stream->MakeReader()->TryRead().close_status(),
              Pointee(StatusIs(absl::StatusCode::kCancelled, "orphaned")));
}

TEST(StreamTest, DemoFilter) {
  class Filter {
   public:
    Filter(ExecutorPtr executor, int factor, StreamReaderPtr reader,
           StreamWriterPtr writer)
        : executor_(std::move(executor)),
          factor_(factor),
          reader_(std::move(reader)),
          writer_(std::move(writer)) {}

    void operator()() && {
      if (writer_ == nullptr) {
        return;  // There are no consumers for the stream.
      }
      for (;;) {
        auto try_read_result = reader_->TryRead();
        if (auto* item = try_read_result.item()) {
          if (item->UnsafeAs<int>() % factor_ != 0) {
            writer_->Write(*item);
          }
        } else if (auto* status = try_read_result.close_status()) {
          std::move(*writer_).Close(std::move(*status));
          break;
        } else {
          reader_->SubscribeOnce([self = std::move(*this)]() mutable {
            self.executor_->Schedule(std::move(self));
          });
          break;
        }
      }
    }

   private:
    ExecutorPtr executor_;
    int factor_;
    StreamReaderPtr reader_;
    StreamWriterPtr writer_;
  };

  const auto executor = GetDefaultExecutor();
  const auto apply_filter = [&](ExecutorPtr executor, int factor,
                                StreamReaderPtr reader) {
    auto [stream, writer] = MakeStream(GetQType<int>());
    Filter(std::move(executor), factor, std::move(reader), std::move(writer))();
    return stream->MakeReader();
  };

  auto [stream, writer] = MakeStream(GetQType<int>());
  auto reader = stream->MakeReader();

  // Setup filters.
  for (int factor : {2, 3, 5, 7}) {
    reader = apply_filter(executor, factor, std::move(reader));
  }

  // Produce items.
  for (int i = 2; i < 100; ++i) {
    writer->Write(TypedRef::FromValue(i));
  };
  std::move(*writer).Close(absl::CancelledError("stop"));

  // Consume items.
  std::vector<int> values;
  for (;;) {
    auto try_read_result = reader->TryRead();
    if (auto* item = try_read_result.item()) {
      values.push_back(item->UnsafeAs<int>());
    } else if (auto* status = try_read_result.close_status()) {
      ASSERT_THAT(*status, StatusIs(absl::StatusCode::kCancelled, "stop"));
      break;
    }
  }
  ASSERT_THAT(values, ElementsAre(11, 13, 17, 19, 23, 29, 31, 37, 41, 43, 47,
                                  53, 59, 61, 67, 71, 73, 79, 83, 89, 97));
}

class StresstestConsumer
    : public std::enable_shared_from_this<StresstestConsumer> {
 public:
  explicit StresstestConsumer(ExecutorPtr executor, StreamReaderPtr reader,
                              int end)
      : executor_(std::move(executor)), reader_(std::move(reader)), end_(end) {}

  void Start() {
    executor_->Schedule([self = shared_from_this()] { self->DoProcessing(); });
  }

  void Wait() { done_.WaitForNotification(); }

 private:
  void DoProcessing() {
    for (;;) {
      auto try_read_result = reader_->TryRead();
      if (auto* item = try_read_result.item()) {
        ASSERT_THAT(item, Pointee(QValueWith<int>(next_++)));
        ASSERT_LE(next_, end_);
      } else if (auto* status = try_read_result.close_status()) {
        ASSERT_OK(*status);
        ASSERT_EQ(next_, end_);
        done_.Notify();
        break;
      } else {
        reader_->SubscribeOnce([self = shared_from_this()]() mutable {
          self->executor_->Schedule(
              [self = std::move(self)] { self->DoProcessing(); });
        });
        break;
      }
    }
  }

  const ExecutorPtr executor_;
  const StreamReaderPtr reader_;
  const int end_;
  int next_ = 0;
  absl::Notification done_;
};

TEST(StreamTest, StressLongStream) {
  constexpr int kItemCount = 1'000'000;

  const auto executor = GetDefaultExecutor();
  auto [stream, writer] = MakeStream(GetQType<int>());

  // Start consumer.
  auto consumer = std::make_shared<StresstestConsumer>(
      executor, stream->MakeReader(), kItemCount);
  consumer->Start();

  // Produce items.
  for (int i = 0; i < kItemCount; ++i) {
    writer->Write(TypedRef::FromValue(i));
  }
  std::move(*writer).Close();

  // Wait for consumer.
  consumer->Wait();
}

TEST(StreamTest, StressConcurrentRead) {
  constexpr int kItemCount = 1'000;
  constexpr int kConsumerCount = 1'000;

  const auto executor = GetDefaultExecutor();
  auto [stream, writer] = MakeStream(GetQType<int>());

  // Start consumers.
  std::vector<std::shared_ptr<StresstestConsumer>> consumers(kConsumerCount);
  for (auto& consumer : consumers) {
    consumer = std::make_shared<StresstestConsumer>(
        executor, stream->MakeReader(), kItemCount);
    consumer->Start();
  }

  // Produce items.
  for (int i = 0; i < kItemCount; ++i) {
    writer->Write(TypedRef::FromValue(i));
  };
  std::move(*writer).Close();

  // Wait for consumers.
  for (auto& consumer : consumers) {
    consumer->Wait();
  }
}

TEST(StreamTest, StressConcurrentSubscribeOnce) {
  constexpr int kItemCount = 1'000;
  constexpr int kSubscriberThreads = 4;

  const auto executor = GetDefaultExecutor();
  auto [stream, writer] = MakeStream(GetQType<int>());
  auto reader = stream->MakeReader();
  auto* reader_ptr = reader.get();

  auto consumer = std::make_shared<StresstestConsumer>(
      executor, std::move(reader), kItemCount);
  consumer->Start();

  absl::Notification subscribers_done[kSubscriberThreads];
  for (int t = 0; t < kSubscriberThreads; ++t) {
    executor->Schedule([reader_ptr, &done = subscribers_done[t]] {
      for (int i = 0; i < kItemCount; ++i) {
        reader_ptr->SubscribeOnce([] {});
      }
      done.Notify();
    });
  }

  for (int i = 0; i < kItemCount; ++i) {
    writer->Write(TypedRef::FromValue(i));
  }
  std::move(*writer).Close();

  consumer->Wait();
  for (auto& done : subscribers_done) {
    done.WaitForNotification();
  }
}

TEST(StreamTest, PanicWhenWriteWrongType) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  ASSERT_DEATH(
      { writer->Write(TypedRef::FromValue(0.0)); },
      "expected a value of type INT32, got FLOAT64");
  ASSERT_DEATH(
      { (void)writer->TryWrite(TypedRef::FromValue(0.0)); },
      "expected a value of type INT32, got FLOAT64");
}

TEST(StreamTest, PanicWhenWriteToClosedStream) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  std::move(*writer).Close();
  ASSERT_DEATH(
      { writer->Write(TypedRef::FromValue(0)); }, "writing to a closed stream");
}

TEST(StreamTest, PanicWhenCloseClosedStream) {
  auto [stream, writer] = MakeStream(GetQType<int>());
  std::move(*writer).Close();
  ASSERT_DEATH({ std::move(*writer).Close(); }, "closing a closed stream");
}

TEST(StreamTest, SingleItemStreamAndReader) {
  auto stream = MakeSingleItemStream(arolla::TypedValue::FromValue(42));
  ASSERT_NE(stream, nullptr);
  EXPECT_EQ(stream->value_qtype(), GetQType<int>());
  StreamReaderPtr readers[] = {
      stream->MakeReader(),
      stream->MakeReader(),
      MakeSingleItemReader(arolla::TypedValue::FromValue(42)),
  };
  for (auto& reader : readers) {
    bool callback_done = false;
    reader->SubscribeOnce([&callback_done] { callback_done = true; });
    EXPECT_TRUE(callback_done);
    EXPECT_THAT(reader->TryRead().item(), Pointee(QValueWith<int>(42)));
    EXPECT_THAT(reader->TryRead().close_status(), Pointee(IsOk()));
  }
}

TEST(StreamTest, ErrorStreamAndReader) {
  auto stream =
      MakeErrorStream(GetQType<int>(), absl::InvalidArgumentError("Boom!"));
  ASSERT_NE(stream, nullptr);
  EXPECT_EQ(stream->value_qtype(), GetQType<int>());
  StreamReaderPtr readers[] = {
      stream->MakeReader(),
      stream->MakeReader(),
      MakeErrorReader(absl::InvalidArgumentError("Boom!")),
  };
  for (auto& reader : readers) {
    bool callback_done = false;
    reader->SubscribeOnce([&callback_done] { callback_done = true; });
    EXPECT_TRUE(callback_done);
    EXPECT_THAT(reader->TryRead().close_status(),
                Pointee(StatusIs(absl::StatusCode::kInvalidArgument, "Boom!")));
  }
}

TEST(StreamTest, OrphanedError) {
  EXPECT_THAT(OrphanedError(),
              StatusIs(absl::StatusCode::kCancelled, "orphaned"));
}

}  // namespace
}  // namespace koladata::functor::parallel
