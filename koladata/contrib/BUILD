# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# C++-only parts of Koda Contrib. See the rest in //py/koladata/ext/contrib.

load("@rules_cc//cc:cc_library.bzl", "cc_library")
load("@rules_cc//cc:cc_test.bzl", "cc_test")

package(default_visibility = ["//visibility:private"])

licenses(["notice"])

cc_library(
    name = "operators",
    srcs = ["operators.cc"],
    copts = ["-fvisibility-inlines-hidden"],
    visibility = ["//visibility:public"],
    deps = [
        ":cascade",
        ":flatten_cyclic_references",
        ":get_attr_or_item",
        ":sanitize_names",
        "//koladata:data_slice",
        "//koladata:data_slice_qtype",
        "//koladata/functor:call",
        "//koladata/functor/parallel:executor",
        "//koladata/functor/parallel:stream",
        "//koladata/functor/parallel:stream_qtype",
        "//koladata/functor/parallel:transform_config_registry",
        "//koladata/internal/op_utils:qexpr",
        "//koladata/operators:lib",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/memory",
        "@com_google_arolla//arolla/qexpr",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/util",
    ],
    alwayslink = 1,
)

cc_library(
    name = "cascade",
    srcs = ["cascade.cc"],
    hdrs = ["cascade.h"],
    deps = [
        "//koladata/functor/parallel:basic_routine",
        "//koladata/functor/parallel:executor",
        "//koladata/functor/parallel:stream",
        "//koladata/functor/parallel:stream_loop_internal",
        "//koladata/functor/parallel:stream_qtype",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/functional:any_invocable",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_absl//absl/synchronization",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/qtype",
    ],
)

cc_test(
    name = "cascade_test",
    srcs = ["cascade_test.cc"],
    deps = [
        ":cascade",
        "//koladata/functor/parallel:eager_executor",
        "//koladata/functor/parallel:stream",
        "//koladata/functor/parallel:stream_qtype",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:status_matchers",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/synchronization",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/qtype/testing",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_googletest//:gtest_main",
    ],
)

cc_library(
    name = "get_attr_or_item",
    srcs = ["get_attr_or_item.cc"],
    hdrs = ["get_attr_or_item.h"],
    deps = [
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata/internal:casting",
        "//koladata/internal:data_bag",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/internal:object_id",
        "//koladata/internal:schema_attrs",
        "//koladata/internal:schema_utils",
        "//koladata/internal/op_utils:collapse",
        "//koladata/internal/op_utils:has",
        "//koladata/internal/op_utils:presence_and",
        "//koladata/internal/op_utils:presence_or",
        "//koladata/operators:lib",
        "@com_google_absl//absl/container:flat_hash_map",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/dense_array/ops",
        "@com_google_arolla//arolla/util",
    ],
)

cc_library(
    name = "flatten_cyclic_references",
    srcs = ["flatten_cyclic_references.cc"],
    hdrs = ["flatten_cyclic_references.h"],
    deps = [
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata:data_slice_qtype",
        "//koladata/internal:data_bag",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/internal:non_deterministic_token",
        "//koladata/internal:object_id",
        "//koladata/internal:schema_attrs",
        "//koladata/internal:uuid_object",
        "//koladata/internal/op_utils:traverse_helper",
        "@com_google_absl//absl/container:flat_hash_map",
        "@com_google_absl//absl/container:flat_hash_set",
        "@com_google_absl//absl/hash",
        "@com_google_absl//absl/log",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_arolla//arolla/dense_array/qtype",
        "@com_google_arolla//arolla/jagged_shape/dense_array/util",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/util",
    ],
)

cc_library(
    name = "sanitize_names",
    srcs = ["sanitize_names.cc"],
    hdrs = ["sanitize_names.h"],
    deps = [
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata/internal:data_bag",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:object_id",
        "//koladata/internal:schema_attrs",
        "//koladata/internal/op_utils:abstract_visitor",
        "//koladata/internal/op_utils:vectorized_traverser",
        "@com_google_absl//absl/container:flat_hash_map",
        "@com_google_absl//absl/container:flat_hash_set",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_absl//absl/types:span",
    ],
)
