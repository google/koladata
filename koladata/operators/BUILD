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

# Arolla Operators on Koda abstractions.
#
# Note: tests for code here are located under
#       py/koladata/operators/tests.
#
# Operators that are available in public namespace, should be stored in `kde`
# namespace, while internal operators used to implement various functionality
# should be under `koda_internal` namespace
# (e.g. `koda_internal.to_arolla_boolean`).

load(
    "@com_google_arolla//arolla/codegen/qexpr:register_operator.bzl",
    "make_optional_type",
    "operator_libraries",
    "operator_overload_list",
)
load(
    "@com_google_arolla//arolla/qexpr/operators/dense_array:lifter.bzl",
    "make_dense_array_type",
)
load("@rules_cc//cc:cc_library.bzl", "cc_library")
load("@rules_cc//cc:cc_test.bzl", "cc_test")

package(default_visibility = [
    "//koladata:internal",
])

licenses(["notice"])

operator_list = [
    # go/keep-sorted start
    ":operator_to_data_slice",
    # go/keep-sorted end
]

cc_library(
    name = "matrix",
    srcs = ["matrix.cc"],
    hdrs = ["matrix.h"],
    deps = [
        ":matrix_helpers",
        "//koladata:data_slice",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/internal:schema_utils",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/util",
        "@eigen",
    ],
)

cc_library(
    name = "operators",
    srcs = ["operators.cc"],
    copts = ["-fvisibility-inlines-hidden"],
    deps = operator_list + [
        ":json",
        ":json_stream",
        ":lib",
        ":matrix",
        ":proto",
        "//koladata:arolla_utils",
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata:data_slice_qtype",
        "//koladata:jagged_shape_qtype",
        "//koladata:object_factories",
        "//koladata:subslice_utils",
        "//koladata/functor/parallel:executor",
        "//koladata/functor/parallel:stream_qtype",
        "//koladata/internal:data_item",
        "//koladata/internal:dtype",
        "//koladata/internal:non_deterministic_token",
        "//koladata/internal/op_utils:qexpr",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_arolla//arolla/qexpr",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/util",
    ],
    alwayslink = 1,
)

cc_library(
    name = "lib",
    srcs = [
        "arolla_bridge.cc",
        "bags.cc",
        "bitwise.cc",
        "comparison.cc",
        "core.cc",
        "curves.cc",
        "dicts.cc",
        "entities.cc",
        "ids.cc",
        "lists.cc",
        "masking.cc",
        "math.cc",
        "memory.cc",
        "non_deterministic_op.cc",
        "objs.cc",
        "predicates.cc",
        "print.cc",
        "schema.cc",
        "schema_filters.cc",
        "shapes.cc",
        "slices.cc",
        "strings.cc",
        "utils.cc",
    ],
    hdrs = [
        "allocation.h",
        "arolla_bridge.h",
        "assertion.h",
        "bags.h",
        "binary_op.h",
        "bitwise.h",
        "comparison.h",
        "core.h",
        "curves.h",
        "dicts.h",
        "entities.h",
        "ids.h",
        "lists.h",
        "masking.h",
        "math.h",
        "memory.h",
        "non_deterministic_op.h",
        "objs.h",
        "predicates.h",
        "print.h",
        "schema.h",
        "schema_filters.h",
        "shapes.h",
        "slices.h",
        "strings.h",
        "unary_op.h",
        "utils.h",
    ],
    copts = ["-fvisibility-inlines-hidden"],
    deps = [
        "//koladata:alloc_utils",
        "//koladata:arolla_utils",
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata:data_slice_qtype",
        "//koladata:jagged_shape_qtype",
        "//koladata:metadata_utils",
        "//koladata:object_factories",
        "//koladata:subslice_utils",
        "//koladata:uuid_utils",
        "//koladata/internal:casting",
        "//koladata/internal:data_bag",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/internal:ellipsis",
        "//koladata/internal:error_utils",
        "//koladata/internal:memory_stats",
        "//koladata/internal:missing_value",
        "//koladata/internal:non_deterministic_token",
        "//koladata/internal:object_id",
        "//koladata/internal:schema_attrs",
        "//koladata/internal:schema_utils",
        "//koladata/internal/op_utils:agg_common_schema",
        "//koladata/internal/op_utils:agg_uuid",
        "//koladata/internal/op_utils:apply_filter",
        "//koladata/internal/op_utils:coalesce_with_filtered",
        "//koladata/internal/op_utils:collapse",
        "//koladata/internal/op_utils:deep_cast",
        "//koladata/internal/op_utils:deep_clone",
        "//koladata/internal/op_utils:deep_uuid",
        "//koladata/internal/op_utils:equal",
        "//koladata/internal/op_utils:error",
        "//koladata/internal/op_utils:extract",
        "//koladata/internal/op_utils:has",
        "//koladata/internal/op_utils:inverse_select",
        "//koladata/internal/op_utils:itemid",
        "//koladata/internal/op_utils:new_ids_like",
        "//koladata/internal/op_utils:presence_and",
        "//koladata/internal/op_utils:presence_or",
        "//koladata/internal/op_utils:print",
        "//koladata/internal/op_utils:qexpr",
        "//koladata/internal/op_utils:reverse",
        "//koladata/internal/op_utils:select",
        "//koladata/proto:proto_schema_utils",
        "@com_google_absl//absl/algorithm:container",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:no_destructor",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/container:flat_hash_map",
        "@com_google_absl//absl/container:inlined_vector",
        "@com_google_absl//absl/functional:overload",
        "@com_google_absl//absl/hash",
        "@com_google_absl//absl/log",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/synchronization",
        "@com_google_absl//absl/time",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/dense_array/ops",
        "@com_google_arolla//arolla/dense_array/qtype",
        "@com_google_arolla//arolla/expr",
        "@com_google_arolla//arolla/expr/eval",
        "@com_google_arolla//arolla/io",
        "@com_google_arolla//arolla/jagged_shape/dense_array/qtype",
        "@com_google_arolla//arolla/jagged_shape/dense_array/util",
        "@com_google_arolla//arolla/jagged_shape/util:concat",
        "@com_google_arolla//arolla/memory",
        "@com_google_arolla//arolla/pwlcurve",
        "@com_google_arolla//arolla/qexpr",
        "@com_google_arolla//arolla/qexpr/operators/bitwise:lib",
        "@com_google_arolla//arolla/qexpr/operators/core:lib",
        "@com_google_arolla//arolla/qexpr/operators/dense_array:lib",
        "@com_google_arolla//arolla/qexpr/operators/math:lib",
        "@com_google_arolla//arolla/qexpr/operators/strings:lib",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/qtype/standard_type_properties",
        "@com_google_arolla//arolla/serving",
        "@com_google_arolla//arolla/util",
    ],
)

cc_test(
    name = "math_benchmarks",
    srcs = ["math_benchmarks.cc"],
    deps = [
        ":lib",
        "//koladata:data_slice",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//py/koladata/operators:cc_operators",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_benchmark//:benchmark_main",
        "@com_google_googletest//:gtest",
    ],
)

cc_test(
    name = "masking_benchmarks",
    srcs = ["masking_benchmarks.cc"],
    deps = [
        ":lib",
        "//koladata:data_slice",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//py/koladata/operators:cc_operators",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/qexpr",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_benchmark//:benchmark_main",
        "@com_google_googletest//:gtest",
    ],
)

cc_test(
    name = "string_benchmarks",
    srcs = ["string_benchmarks.cc"],
    deps = [
        ":lib",
        "//koladata:data_slice",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//py/koladata/operators:cc_operators",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_benchmark//:benchmark_main",
        "@com_google_googletest//:gtest",
    ],
)

cc_library(
    name = "json",
    srcs = ["json.cc"],
    hdrs = ["json.h"],
    deps = [
        ":json_stream_parser",
        ":lib",
        "//koladata:arolla_utils",
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata:metadata_utils",
        "//koladata:object_factories",
        "//koladata/internal:casting",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/internal:missing_value",
        "//koladata/internal:non_deterministic_token",
        "//koladata/internal:object_id",
        "//koladata/internal:schema_attrs",
        "//koladata/internal:schema_utils",
        "//koladata/internal/op_utils:json_stream",
        "@com_github_nlohmann_json//:json",
        "@com_google_absl//absl/container:flat_hash_set",
        "@com_google_absl//absl/log",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/memory",
        "@com_google_arolla//arolla/qexpr/operators/strings:lib",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/util",
    ],
)

cc_library(
    name = "json_stream_parser",
    srcs = ["json_stream_parser.cc"],
    hdrs = ["json_stream_parser.h"],
    deps = [
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/strings:string_view",
    ],
)

cc_test(
    name = "json_stream_parser_test",
    srcs = ["json_stream_parser_test.cc"],
    deps = [
        ":json_stream_parser",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_matchers",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_googletest//:gtest_main",
    ],
)

cc_library(
    name = "proto",
    srcs = ["proto.cc"],
    hdrs = ["proto.h"],
    deps = [
        ":lib",
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata:uuid_utils",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/internal:non_deterministic_token",
        "//koladata/internal:schema_attrs",
        "//koladata/proto:from_proto",
        "//koladata/proto:proto_schema_utils",
        "//koladata/proto:to_proto",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/qexpr",
        "@com_google_arolla//arolla/util",
        "@com_google_protobuf//:json_util",
        "@com_google_protobuf//:protobuf",
        "@com_google_protobuf//:protobuf_headers",
    ],
)

cc_library(
    name = "json_stream",
    srcs = ["json_stream.cc"],
    hdrs = ["json_stream.h"],
    deps = [
        "//koladata:arolla_utils",
        "//koladata:data_slice",
        "//koladata:data_slice_qtype",
        "//koladata/functor/parallel:basic_routine",
        "//koladata/functor/parallel:executor",
        "//koladata/functor/parallel:stream",
        "//koladata/internal:dtype",
        "//koladata/internal/op_utils:json_stream",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/container:inlined_vector",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/util",
    ],
)

cc_library(
    name = "matrix_helpers",
    srcs = ["matrix_helpers.cc"],
    hdrs = ["matrix_helpers.h"],
    deps = [
        "//koladata:data_slice",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/internal:schema_utils",
        "@com_google_absl//absl/log:check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_macros",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/util",
    ],
)

cc_test(
    name = "matrix_helpers_test",
    srcs = ["matrix_helpers_test.cc"],
    deps = [
        ":matrix_helpers",
        "//koladata:data_slice",
        "//koladata:test_utils",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_matchers",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_googletest//:gtest_main",
    ],
)

cc_test(
    name = "proto_benchmarks",
    srcs = ["proto_benchmarks.cc"],
    deps = [
        ":proto",
        "//koladata:data_slice",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/proto/testing:test_proto2_cc_proto",
        "@com_google_absl//absl/log:check",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/qexpr",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_benchmark//:benchmark_main",
        "@com_google_googletest//:gtest",
        "@com_google_protobuf//:protobuf",
    ],
)

to_data_slice_types = [
    "int32_t",
    "int64_t",
    "float",
    "double",
    "bool",
    "::arolla::Unit",
    "::arolla::Text",
    "::arolla::Bytes",
]

operator_libraries(
    name = "operator_to_data_slice",
    operator_name = "koda_internal._to_data_slice",
    overloads = operator_overload_list(
        hdrs = ["arolla_bridge.h"],
        arg_lists = [[t] for t in to_data_slice_types] +
                    [[make_optional_type(t)] for t in to_data_slice_types] +
                    [[make_dense_array_type(t)] for t in to_data_slice_types],
        op_class = "::koladata::ops::ToDataSliceOp",
        deps = [":lib"],
    ),
)

cc_test(
    name = "arolla_bridge_test",
    srcs = ["arolla_bridge_test.cc"],
    deps = [
        ":lib",
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata:object_factories",
        "//koladata:test_utils",
        "//koladata/internal:data_item",
        "//koladata/internal:dtype",
        "//koladata/internal:object_id",
        "//koladata/internal/testing:matchers",
        "//koladata/testing:matchers",
        "//koladata/testing:test_env",
        "@com_google_absl//absl/hash:hash_testing",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_matchers",
        "@com_google_absl//absl/types:span",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/expr/operators/all",
        "@com_google_arolla//arolla/qexpr/operators/all",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_arolla//arolla/util/testing",
        "@com_google_googletest//:gtest_main",
    ],
)

cc_test(
    name = "binary_op_test",
    srcs = ["binary_op_test.cc"],
    deps = [
        ":lib",
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata:object_factories",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/testing:matchers",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_matchers",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_arolla//arolla/dense_array",
        "@com_google_arolla//arolla/memory",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_googletest//:gtest_main",
    ],
)

cc_test(
    name = "unary_op_test",
    srcs = ["unary_op_test.cc"],
    deps = [
        ":lib",
        "//koladata:data_slice",
        "//koladata:test_utils",
        "//koladata/internal:data_item",
        "//koladata/internal:data_slice",
        "//koladata/internal:dtype",
        "//koladata/testing:matchers",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_matchers",
        "@com_google_absl//absl/status:statusor",
        "@com_google_arolla//arolla/memory",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_arolla//arolla/util/testing",
        "@com_google_googletest//:gtest_main",
    ],
)

cc_test(
    name = "json_internal_test",
    srcs = ["json_internal_test.cc"],
    deps = [
        ":json",
        "//koladata:data_bag",
        "//koladata:data_slice",
        "//koladata:object_factories",
        "//koladata:test_utils",
        "//koladata/internal:data_item",
        "//koladata/internal:dtype",
        "//koladata/internal:non_deterministic_token",
        "//koladata/internal:schema_attrs",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:status_matchers",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_googletest//:gtest_main",
    ],
)

cc_test(
    name = "print_test",
    srcs = ["print_test.cc"],
    deps = [
        "//koladata:data_slice_qtype",
        "//koladata:test_utils",
        "//koladata/internal:non_deterministic_token",
        "//py/koladata/operators:cc_operators",
        "@com_google_absl//absl/cleanup",
        "@com_google_absl//absl/status:status_matchers",
        "@com_google_arolla//arolla/expr/testing",
        "@com_google_arolla//arolla/qtype",
        "@com_google_arolla//arolla/util",
        "@com_google_arolla//arolla/util:status_backport",
        "@com_google_arolla//arolla/util/testing",
        "@com_google_googletest//:gtest_main",
    ],
)
