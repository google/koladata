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
#include "py/koladata/types/data_slice.h"

#include <Python.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/base/no_destructor.h"
#include "absl/base/nullability.h"
#include "absl/container/flat_hash_set.h"
#include "absl/hash/hash.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/expr/expr.h"
#include "arolla/expr/quote.h"
#include "arolla/jagged_shape/dense_array/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/typed_value.h"
#include "arolla/util/bytes.h"
#include "arolla/util/refcount_ptr.h"
#include "arolla/util/status.h"
#include "arolla/util/text.h"
#include "arolla/util/unit.h"
#include "koladata/adoption_utils.h"
#include "koladata/arolla_utils.h"
#include "koladata/casting.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/data_slice_repr.h"
#include "koladata/error_repr_utils.h"
#include "koladata/expr/expr_operators.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/missing_value.h"
#include "koladata/internal/object_id.h"
#include "koladata/object_factories.h"
#include "koladata/operators/core.h"
#include "koladata/operators/masking.h"
#include "koladata/operators/schema.h"
#include "koladata/operators/slices.h"
#include "koladata/proto/to_proto.h"
#include "koladata/uuid_utils.h"
#include "google/protobuf/message.h"
#include "py/arolla/abc/py_expr.h"
#include "py/arolla/abc/py_qvalue.h"
#include "py/arolla/abc/py_qvalue_specialization.h"
#include "py/arolla/py_utils/py_hash.h"
#include "py/arolla/py_utils/py_utils.h"
#include "py/koladata/base/boxing.h"
#include "py/koladata/base/py_args.h"
#include "py/koladata/base/py_conversions/to_py.h"
#include "py/koladata/base/py_utils.h"
#include "py/koladata/base/pybind11_protobuf_wrapper.h"
#include "py/koladata/base/to_py_object.h"
#include "py/koladata/base/wrap_utils.h"
#include "py/koladata/fstring/fstring_processor.h"

namespace koladata::python {
namespace {

using ::arolla::python::PyObjectPtr;
using ::koladata::internal::MissingValue;
using ::koladata::internal::ObjectId;

// If `db` is not nullptr, adopt collected DataBags into it. This utility is
// useful, in order to rely on error reporting from lower-level utilities that
// do not work on DataSlices without DataBags.
absl::Status TryAdoptInto(const AdoptionQueue& adoption_queue,
                          const absl_nullable DataBagPtr& db) {
  if (db == nullptr) {
    return absl::OkStatus();
  }
  arolla::python::ReleasePyGIL guard;
  return adoption_queue.AdoptInto(*db);
}

DataSlice AsMask(bool b) {
  return *DataSlice::Create(
      b ? internal::DataItem(arolla::kUnit) : internal::DataItem(),
      internal::DataItem(schema::kMask));
}

PyObject* absl_nullable PyDataSlice_get_bag(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  auto db = UnsafeDataSliceRef(self).GetBag();
  return arolla::python::WrapAsPyQValue(arolla::TypedValue::FromValue(db));
}

PyObject* absl_nullable PyDataSlice_has_bag(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  return WrapPyDataSlice(AsMask(UnsafeDataSliceRef(self).GetBag() != nullptr));
}

PyObject* absl_nullable PyDataSlice_with_bag(PyObject* self, PyObject* db) {
  arolla::python::DCheckPyGIL();
  if (db == Py_None) {
    return WrapPyDataSlice(UnsafeDataSliceRef(self).WithBag(nullptr));
  }
  std::optional<DataBagPtr> db_ptr = UnwrapDataBagPtr(db, "db");
  if (!db_ptr) {
    return nullptr;
  }
  return WrapPyDataSlice(UnsafeDataSliceRef(self).WithBag(*std::move(db_ptr)));
}

PyObject* absl_nullable PyDataSlice_no_bag(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  return WrapPyDataSlice(UnsafeDataSliceRef(self).WithBag(nullptr));
}

// classmethod
PyObject* absl_nullable PyDataSlice_from_vals(PyTypeObject* cls,
                                              PyObject* const* py_args,
                                              Py_ssize_t nargs,
                                              PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/1, /*parse_kwargs=*/false, "schema");
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  PyObject* list = py_args[0];
  std::optional<DataSlice> schema;
  if (!UnwrapDataSliceOptionalArg(args.pos_kw_values[0], "schema", schema)) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(auto ds, DataSliceFromPyValueWithAdoption(list, schema),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(ds));
}

PyObject* absl_nullable PyDataSlice_internal_as_py(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  absl::StatusOr<arolla::python::PyObjectPtr> res = PyObjectFromDataSlice(ds);
  if (!res.ok()) {
    arolla::python::SetPyErrFromStatus(res.status());
    return nullptr;
  }
  return res->release();
}

PyObject* absl_nullable PyDataSlice_internal_as_arolla_value(PyObject* self,
                                                             PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  ASSIGN_OR_RETURN(auto value, DataSliceToArollaValue(ds),
                   arolla::python::SetPyErrFromStatus(_));
  return arolla::python::WrapAsPyQValue(value);
}

PyObject* absl_nullable PyDataSlice_internal_as_dense_array(PyObject* self,
                                                            PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  ASSIGN_OR_RETURN(auto array, DataSliceToDenseArray(ds),
                   arolla::python::SetPyErrFromStatus(_));
  return arolla::python::WrapAsPyQValue(array);
}

PyObject* absl_nullable PyDataSlice_to_proto(PyObject* self,
                                             PyObject* const* py_args,
                                             Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataSlice& slice = UnsafeDataSliceRef(self);
  const size_t num_messages = slice.present_count();
  if (slice.GetShape().rank() > 1) {
    PyErr_Format(PyExc_ValueError,
                 "to_proto expects a DataSlice with ndim 0 or 1, got ndim=%d",
                 slice.GetShape().rank());
    return nullptr;
  }

  if (nargs != 1) {
    PyErr_Format(PyExc_ValueError,
                 "to_proto accepts exactly 1 arguments, got %d", nargs);
    return nullptr;
  }
  if (!PyType_Check(py_args[0])) {
    PyErr_Format(PyExc_TypeError,
                 "to_proto expects message_class to be a proto class, got %s",
                 Py_TYPE(py_args[0])->tp_name);
    return nullptr;
  }

  // Construct an empty python message object using the python message class,
  // then convert it to a C++ message object, to get access to the New method.
  // This allows us to create additional mutable C++ message objects directly.
  PyObject* py_message_class = py_args[0];  // Borrowed.
  auto py_empty_message =
      arolla::python::PyObjectPtr::Own(PyObject_CallNoArgs(py_message_class));
  if (py_empty_message == nullptr) {
    return nullptr;
  }
  bool using_fast_cpp_proto = IsFastCppPyProtoMessage(py_empty_message.get());
  ASSIGN_OR_RETURN((auto [empty_message, empty_message_owner]),
                   UnwrapPyProtoMessage(py_empty_message.get()),
                   arolla::python::SetPyErrFromStatus(_));

  std::vector<std::unique_ptr<google::protobuf::Message>> messages;
  messages.reserve(num_messages);
  std::vector<google::protobuf::Message*> message_ptrs;
  message_ptrs.reserve(num_messages);
  for (size_t i = 0; i < num_messages; ++i) {
    messages.emplace_back(empty_message->New());
    message_ptrs.push_back(messages.back().get());
  }

  ASSIGN_OR_RETURN(auto flat_slice,
                   slice.Reshape(slice.GetShape().FlatFromSize(slice.size())),
                   arolla::python::SetPyErrFromStatus(_));
  ASSIGN_OR_RETURN(auto mask, ops::Has(flat_slice),
                   arolla::python::SetPyErrFromStatus(_));
  ASSIGN_OR_RETURN(auto dense_flat_slice,
                   ops::Select(std::move(flat_slice), mask,
                               DataSlice::CreatePrimitive(false)),
                   arolla::python::SetPyErrFromStatus(_));

  RETURN_IF_ERROR(ToProto(std::move(dense_flat_slice), message_ptrs))
      .With(arolla::python::SetPyErrFromStatus);

  // If the input was a DataItem, return a single message (or None).
  if (slice.is_item()) {
    if (num_messages == 0) {
      Py_RETURN_NONE;
    } else {
      auto py_message = WrapProtoMessage(
          std::move(messages[0]), py_message_class, using_fast_cpp_proto);
      if (py_message == nullptr) {
        return nullptr;
      }
      return py_message.release();
    }
  }

  const auto& mask_impl = mask.impl<internal::DataSliceImpl>();
  const arolla::DenseArray<arolla::Unit>* mask_values =
      mask_impl.is_empty_and_unknown() ? nullptr
                                       : &mask_impl.values<arolla::Unit>();

  auto py_result_list =
      arolla::python::PyObjectPtr::Own(PyList_New(slice.size()));
  if (py_result_list == nullptr) {
    return nullptr;
  }
  Py_ssize_t i_message = 0;
  for (Py_ssize_t i = 0; i < slice.size(); ++i) {
    if (mask_values == nullptr || !mask_values->present(i)) {
      PyList_SET_ITEM(py_result_list.get(), i, Py_NewRef(Py_None));
      continue;
    }
    auto py_message = WrapProtoMessage(std::move(messages[i_message]),
                                       py_message_class, using_fast_cpp_proto);
    ++i_message;
    if (py_message == nullptr) {
      return nullptr;
    }
    PyList_SET_ITEM(py_result_list.get(), i, py_message.release());
  }
  DCHECK_EQ(i_message, num_messages);

  return py_result_list.release();
}

// NOTE: Used to optimize the GetAttr by calling GenericGetAttr only if it is a
// method.
absl::flat_hash_set<absl::string_view>&
PyDataSlice_GetReservedAttrsWithoutLeadingUnderscore();

// Returns true if the given attr_name is be possible to access through
// `getattr(slice, my_attr)`. For example, it should not be an already reserved
// attr.
bool IsCompliantAttrName(absl::string_view attr_name) {
  return (attr_name.empty() || attr_name[0] != '_') &&
         !PyDataSlice_GetReservedAttrsWithoutLeadingUnderscore().contains(
             attr_name);
}

PyObject* absl_nullable PyDataSlice_getattro(PyObject* self,
                                             PyObject* attr_name) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  Py_ssize_t size;
  const char* attr_name_ptr = PyUnicode_AsUTF8AndSize(attr_name, &size);
  if (attr_name_ptr == nullptr) {
    return nullptr;
  }
  auto attr_name_view = absl::string_view(attr_name_ptr, size);
  // NOTE: DataBag attributes starting with '_' or that share the same name as
  // some of the methods/reserved attrs can still be fetched by using a method
  // <DataSlice>.get_attr.
  if (!IsCompliantAttrName(attr_name_view)) {
    // Calling GenericGetAttr conditionally for performance reasons, as that
    // function covers a lot of Python's core functionality (fetching method
    // names, which is a lookup into __class__ and its base classes, etc.)
    return PyObject_GenericGetAttr(self, attr_name);
  }
  DataSlice self_ds = UnsafeDataSliceRef(self);
  // NOTE: we don't SetPyErrFromStatus if self_ds.GetAttr returns an error. This
  // results ignoring all the special payloads and error causes. Generally, it
  // is not a clean solution, a better one would be to add a special payload to
  // raise an AttributeError. However, we want this behavior only for getattro,
  // and not for the other GetAttr calls + set of errors that GetAttr. So a
  // simpler local option seems to be sufficient here.
  ASSIGN_OR_RETURN(
      auto res, self_ds.GetAttr(attr_name_view),
      PyErr_Format(PyExc_AttributeError, "%s",
                   std::string(absl::Status(std::move(_)).message()).c_str()));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataSlice_get_attr(PyObject* self,
                                             PyObject* const* py_args,
                                             Py_ssize_t nargs,
                                             PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/1, /*parse_kwargs=*/false, "default");
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  std::optional<DataSlice> res;
  const auto& self_ds = UnsafeDataSliceRef(self);
  if (PyUnicode_Check(args.pos_only_args[0])) {
    Py_ssize_t size;
    const char* attr_name_ptr =
        PyUnicode_AsUTF8AndSize(args.pos_only_args[0], &size);
    if (attr_name_ptr == nullptr) {
      return nullptr;
    }
    auto attr_name_view = absl::string_view(attr_name_ptr, size);
    if (args.pos_kw_values[0] == nullptr) {
      ASSIGN_OR_RETURN(res, self_ds.GetAttr(attr_name_view),
                       arolla::python::SetPyErrFromStatus(_));
    } else {
      ASSIGN_OR_RETURN(auto default_value,
                       DataSliceFromPyValueNoAdoption(args.pos_kw_values[0]),
                       arolla::python::SetPyErrFromStatus(_));
      ASSIGN_OR_RETURN(
          res, self_ds.GetAttrWithDefault(attr_name_view, default_value),
          arolla::python::SetPyErrFromStatus(_));
    }
  } else {
    const DataSlice* attr_name =
        UnwrapDataSlice(args.pos_only_args[0], "attr_name");
    if (attr_name == nullptr) {
      return nullptr;
    }
    if (args.pos_kw_values[0] == nullptr) {
      ASSIGN_OR_RETURN(res, koladata::ops::GetAttr(self_ds, *attr_name),
                       arolla::python::SetPyErrFromStatus(_));
    } else {
      ASSIGN_OR_RETURN(auto default_value,
                       DataSliceFromPyValueNoAdoption(args.pos_kw_values[0]),
                       arolla::python::SetPyErrFromStatus(_));
      ASSIGN_OR_RETURN(
          res,
          koladata::ops::GetAttrWithDefault(self_ds, *attr_name, default_value),
          arolla::python::SetPyErrFromStatus(_));
    }
  }
  return WrapPyDataSlice(*std::move(res));
}

int PyDataSlice_setattro(PyObject* self, PyObject* attr_name, PyObject* value) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  Py_ssize_t size;
  const char* attr_name_ptr = PyUnicode_AsUTF8AndSize(attr_name, &size);
  if (attr_name_ptr == nullptr) {
    return -1;
  }
  auto attr_name_view = absl::string_view(attr_name_ptr, size);
  // NOTE: DataBag attributes starting with '_' or that share the same name as
  // some of the methods/reserved attrs can still be set by using a method
  // <DataSlice>.set_attr.
  if (!IsCompliantAttrName(attr_name_view)) {
    return PyObject_GenericSetAttr(self, attr_name, value);
  }
  const auto& self_ds = UnsafeDataSliceRef(self);
  if (value == nullptr) {
    if (auto status = self_ds.DelAttr(attr_name_view); !status.ok()) {
      arolla::python::SetPyErrFromStatus(status);
      return -1;
    }
    return 0;
  }
  AdoptionQueue adoption_queue;
  ASSIGN_OR_RETURN(auto value_ds,
                   AssignmentRhsFromPyValue(self_ds, value, adoption_queue),
                   (arolla::python::SetPyErrFromStatus(_), -1));
  auto status = self_ds.SetAttr(attr_name_view, value_ds);
  if (status.ok()) {
    arolla::python::ReleasePyGIL guard;
    status = adoption_queue.AdoptInto(*self_ds.GetBag());
  }
  if (!status.ok()) {
    arolla::python::SetPyErrFromStatus(KodaErrorCausedByIncompatibleSchemaError(
        std::move(status), self_ds.GetBag(), value_ds.GetBag(), self_ds));
    return -1;
  }
  return 0;
}

PyObject* absl_nullable PyDataSlice_set_attr(PyObject* self,
                                             PyObject* const* py_args,
                                             Py_ssize_t nargs,
                                             PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor<FastcallArgParser> parser(
      /*pos_only_n=*/2, /*parse_kwargs=*/false, "overwrite_schema");
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }

  const auto& self_ds = UnsafeDataSliceRef(self);
  AdoptionQueue adoption_queue;
  ASSIGN_OR_RETURN(
      auto value_ds,
      AssignmentRhsFromPyValue(self_ds, py_args[1], adoption_queue),
      arolla::python::SetPyErrFromStatus(_));
  bool overwrite_schema = false;
  if (PyObject* py_overwrite_schema = args.pos_kw_values[0];
      py_overwrite_schema != nullptr) {
    if (!PyBool_Check(py_overwrite_schema)) {
      PyErr_Format(PyExc_TypeError,
                   "expected bool for `overwrite_schema`, got: %s",
                   Py_TYPE(py_overwrite_schema)->tp_name);
      return nullptr;
    }
    overwrite_schema = PyObject_IsTrue(py_overwrite_schema);
  }
  if (PyUnicode_Check(args.pos_only_args[0])) {
    Py_ssize_t size;
    const char* attr_name_ptr =
        PyUnicode_AsUTF8AndSize(args.pos_only_args[0], &size);
    if (attr_name_ptr == nullptr) {
      return nullptr;
    }
    auto attr_name_view = absl::string_view(attr_name_ptr, size);
    RETURN_IF_ERROR(self_ds.SetAttr(attr_name_view, value_ds, overwrite_schema))
        .With([&](absl::Status status) {
          return arolla::python::SetPyErrFromStatus(
              KodaErrorCausedByIncompatibleSchemaError(
                  std::move(status), self_ds.GetBag(), value_ds.GetBag(),
                  self_ds));
        });
  } else {
    const DataSlice* attr_name =
        UnwrapDataSlice(args.pos_only_args[0], "attr_name");
    if (attr_name == nullptr) {
      return nullptr;
    }
    RETURN_IF_ERROR(self_ds.SetAttr(*attr_name, value_ds, overwrite_schema))
        .With([&](absl::Status status) {
          return arolla::python::SetPyErrFromStatus(
              KodaErrorCausedByIncompatibleSchemaError(
                  std::move(status), self_ds.GetBag(), value_ds.GetBag(),
                  self_ds));
        });
  }
  RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                   adoption_queue.AdoptInto(*self_ds.GetBag())))
      .With(arolla::python::SetPyErrFromStatus);
  Py_RETURN_NONE;
}

PyObject* absl_nullable PyDataSlice_set_attrs(PyObject* self,
                                              PyObject* const* py_args,
                                              Py_ssize_t nargs,
                                              PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor parser(
      FastcallArgParser(/*pos_only_n=*/0, /*parse_kwargs=*/true,
                        /*kw_only_arg_names=*/{"overwrite_schema"}));

  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  bool overwrite_schema = false;
  if (!ParseBoolArg(args, "overwrite_schema", overwrite_schema)) {
    return nullptr;
  }
  AdoptionQueue adoption_queue;
  const DataSlice& self_ds = UnsafeDataSliceRef(self);
  ASSIGN_OR_RETURN(
      std::vector<DataSlice> values,
      ConvertArgsToDataSlices(self_ds.GetBag(), args.kw_values, adoption_queue),
      arolla::python::SetPyErrFromStatus(_));
  RETURN_IF_ERROR(self_ds.SetAttrs(args.kw_names, values, overwrite_schema))
      .With([&](absl::Status status) {
        // TODO: Move both adoption and error handling to SetAttr.
        return arolla::python::SetPyErrFromStatus(
            KodaErrorCausedByIncompatibleSchemaError(
                std::move(status), self_ds.GetBag(), values, self_ds));
      });
  RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                   adoption_queue.AdoptInto(*self_ds.GetBag())))
      .With(arolla::python::SetPyErrFromStatus);
  Py_RETURN_NONE;
}

PyObject* absl_nullable PyDataSlice_set_metadata(PyObject* self,
                                                 PyObject* const* py_args,
                                                 Py_ssize_t nargs,
                                                 PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor parser(
      FastcallArgParser(/*pos_only_n=*/0, /*parse_kwargs=*/true,
                        /*kw_only_arg_names=*/{}));

  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  const DataSlice& self_ds = UnsafeDataSliceRef(self);
  const DataBagPtr& self_db = self_ds.GetBag();
  if (self_db == nullptr) {
    return arolla::python::SetPyErrFromStatus(absl::InvalidArgumentError(
        "failed to set metadata; the DataSlice is a reference without a bag"));
  }
  AdoptionQueue adoption_queue;
  ASSIGN_OR_RETURN(
      std::vector<DataSlice> values,
      ConvertArgsToDataSlices(self_db, args.kw_values, adoption_queue),
      arolla::python::SetPyErrFromStatus(_));

  RETURN_IF_ERROR(koladata::SetMetadata(self_ds, args.kw_names, values))
      .With([&](absl::Status status) {
        return arolla::python::SetPyErrFromStatus(
            KodaErrorCausedByIncompatibleSchemaError(
                std::move(status), self_db, values, self_ds));
      });

  RETURN_IF_ERROR(((void)arolla::python::ReleasePyGIL(),
                   adoption_queue.AdoptInto(*self_db)))
      .With(arolla::python::SetPyErrFromStatus);
  Py_RETURN_NONE;
}

// Converts `key` into a DataItem if `key` is a supported Python scalar or
// returns `key` as a DataSlice if it already is a DataSlice. Otherwise, returns
// an Error.
absl::StatusOr<DataSlice> ConvertKeyToDataSlice(PyObject* key) {
  ASSIGN_OR_RETURN(DataSlice key_ds, DataSliceFromPyValueNoAdoption(key));
  if (key_ds.GetShape().rank() > 0 &&
      !PyType_IsSubtype(Py_TYPE(key), PyDataSlice_Type())) {
    return absl::InvalidArgumentError(
        "passing a Python list/tuple to a Koda operation is ambiguous; "
        "please use kd.slice(...) to create a slice or a multi-dimensional "
        "slice, and kd.list(...) to create a single Koda list.");
  }
  return key_ds;
}

struct Slice {
  std::optional<int64_t> start;
  std::optional<int64_t> stop;
  std::optional<int64_t> step;
};

// Unpacks the provided Python slice into optional int64 values. Each value must
// be interpretable as an INT64 DataItem.
absl::StatusOr<Slice> UnpackSlice(PyObject* absl_nonnull slice_o) {
  arolla::python::DCheckPyGIL();
  DCHECK(PySlice_Check(slice_o));
  PySliceObject* slice = reinterpret_cast<PySliceObject*>(slice_o);
  auto get_index = [](absl::string_view name,
                      PyObject* v) -> absl::StatusOr<std::optional<int64_t>> {
    ASSIGN_OR_RETURN(
        DataSlice ds, DataItemFromPyValue(v),
        _ << "during unpacking of the '" << name << "' slice argument");
    ASSIGN_OR_RETURN(
        ds, CastToNarrow(ds, internal::DataItem(schema::kInt64)),
        _ << "during unpacking of the '" << name << "' slice argument");
    if (ds.item().has_value()) {
      return ds.item().value<int64_t>();
    } else {
      return std::nullopt;
    }
  };

  ASSIGN_OR_RETURN(auto start, get_index("start", slice->start));
  ASSIGN_OR_RETURN(auto stop, get_index("stop", slice->stop));
  ASSIGN_OR_RETURN(auto step, get_index("step", slice->step));
  return Slice{.start = start, .stop = stop, .step = step};
}

PyObject* absl_nullable PyDataSlice_subscript(PyObject* self, PyObject* key) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const DataSlice& self_ds = UnsafeDataSliceRef(self);
  if (key && PySlice_Check(key)) {
    ASSIGN_OR_RETURN(Slice slice, UnpackSlice(key),
                     arolla::python::SetPyErrFromStatus(_));
    if (slice.step.value_or(1) != 1) {
      PyErr_SetString(PyExc_ValueError,
                      "Slice with step != 1 is not supported");
      return nullptr;
    }
    ASSIGN_OR_RETURN(auto collection_type, self_ds.GuessCollectionType(),
                     arolla::python::SetPyErrFromStatus(_));
    switch (collection_type) {
      case DataSlice::CollectionType::kList:
      case DataSlice::CollectionType::kEmptyAndUnknown: {
        ASSIGN_OR_RETURN(
            auto res, self_ds.ExplodeList(slice.start.value_or(0), slice.stop),
            arolla::python::SetPyErrFromStatus(_));
        return WrapPyDataSlice(std::move(res));
      }
      case DataSlice::CollectionType::kDict: {
        if (slice.start.has_value() || slice.stop.has_value()) {
          PyErr_SetString(PyExc_ValueError,
                          "slice with start or stop is not supported for "
                          "dictionaries");
          return nullptr;
        }
        ASSIGN_OR_RETURN(auto res, self_ds.GetDictValues(),
                         arolla::python::SetPyErrFromStatus(_));
        return WrapPyDataSlice(std::move(res));
      }
    }
  }
  // __getitem__(Expr, Any) is handled by KodaView, but __getitem__(DataSlice,
  // Expr) we have to handle here.
  if (arolla::python::IsPyExprInstance(key)) {
    auto key_expr = arolla::python::UnwrapPyExpr(key);
    ASSIGN_OR_RETURN(
        auto ds_literal,
        koladata::expr::MakeLiteral(arolla::TypedValue::FromValue(self_ds)),
        arolla::python::SetPyErrFromStatus(_));
    ASSIGN_OR_RETURN(
        auto result_expr,
        arolla::expr::BindOp("kd.core.get_item",
                             {std::move(ds_literal), std::move(key_expr)}, {}),
        arolla::python::SetPyErrFromStatus(_));
    return arolla::python::WrapAsPyExpr(std::move(result_expr));
  }
  ASSIGN_OR_RETURN(auto key_ds, ConvertKeyToDataSlice(key),
                   arolla::python::SetPyErrFromStatus(_));
  ASSIGN_OR_RETURN(auto res, self_ds.GetItem(key_ds),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

int PyDataSlice_ass_subscript(PyObject* self, PyObject* key, PyObject* value) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  std::optional<DataSlice> value_ds;
  const DataSlice& self_ds = UnsafeDataSliceRef(self);
  AdoptionQueue adoption_queue;
  auto set_py_err_from_status = [](const absl::Status& status) {
    arolla::python::SetPyErrFromStatus(status);
    return -1;
  };
  if (value) {
    ASSIGN_OR_RETURN(value_ds,
                     AssignmentRhsFromPyValue(self_ds, value, adoption_queue),
                     set_py_err_from_status(_));
    RETURN_IF_ERROR(TryAdoptInto(adoption_queue, self_ds.GetBag()))
        .With(set_py_err_from_status);
    value_ds = std::move(value_ds)->WithBag(self_ds.GetBag());
  }
  if (key && PySlice_Check(key)) {
    ASSIGN_OR_RETURN(Slice slice, UnpackSlice(key), set_py_err_from_status(_));
    if (slice.step.value_or(1) != 1) {
      PyErr_SetString(PyExc_ValueError,
                      "slices with step != 1 are not supported");
      return -1;
    }
    if (value_ds.has_value()) {
      RETURN_IF_ERROR(
          self_ds.ReplaceInList(slice.start.value_or(0), slice.stop, *value_ds))
          .With(set_py_err_from_status);
    } else {
      RETURN_IF_ERROR(self_ds.RemoveInList(slice.start.value_or(0), slice.stop))
          .With(set_py_err_from_status);
    }
  } else {
    ASSIGN_OR_RETURN(DataSlice key_ds, ConvertKeyToDataSlice(key),
                     set_py_err_from_status(_));
    ASSIGN_OR_RETURN(auto collection_type, self_ds.GuessCollectionType(),
                     set_py_err_from_status(_));
    switch (collection_type) {
      case DataSlice::CollectionType::kList:
        if (value_ds.has_value()) {
          RETURN_IF_ERROR(self_ds.SetInList(key_ds, *value_ds))
              .With(set_py_err_from_status);
        } else {
          RETURN_IF_ERROR(self_ds.RemoveInList(key_ds))
              .With(set_py_err_from_status);
        }
        break;
      case DataSlice::CollectionType::kDict:
      case DataSlice::CollectionType::kEmptyAndUnknown:
        if (!value_ds.has_value()) {
          ASSIGN_OR_RETURN(value_ds,
                           DataSlice::Create(internal::DataItem(),
                                             internal::DataItem(schema::kNone)),
                           set_py_err_from_status(_));
        }
        RETURN_IF_ERROR(self_ds.SetInDict(key_ds, *value_ds))
            .With(set_py_err_from_status);
        break;
    }
  }
  return 0;
}

PyObject* PyDataSlice_str_with_options(PyObject* self,
                                       const ReprOption& option) {
  const DataSlice& self_ds = UnsafeDataSliceRef(self);
  std::string result;
  absl::StatusOr<std::string> item_str = DataSliceToStr(self_ds, option);
  if (item_str.ok()) {
    result = *std::move(item_str);
  } else {
    self_ds.VisitImpl(
        [&](const auto& impl) { return absl::StrAppend(&result, impl); });
    absl::StrAppend(&result, "[", item_str.status().ToString(), "]");
  }

  return PyUnicode_FromStringAndSize(result.c_str(), result.size());
}

PyObject* PyDataSlice_str(PyObject* self) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  return PyDataSlice_str_with_options(
      self, ReprOption{.strip_quotes = true, .show_attributes = true});
}

PyObject* absl_nullable PyDataSlice_get_keys(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  DataSlice self_ds = UnsafeDataSliceRef(self);
  ASSIGN_OR_RETURN(auto res, self_ds.GetDictKeys(),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataSlice_append(PyObject* self,
                                           PyObject* const* args,
                                           Py_ssize_t nargs) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  if (nargs != 1) {
    PyErr_SetString(
        PyExc_ValueError,
        "DataSlice.append accepts exactly 1 argument: the value to add");
    return nullptr;
  }
  const DataSlice& self_ds = UnsafeDataSliceRef(self);
  AdoptionQueue adoption_queue;
  ASSIGN_OR_RETURN(auto items,
                   AssignmentRhsFromPyValue(self_ds, args[0], adoption_queue),
                   arolla::python::SetPyErrFromStatus(_));
  RETURN_IF_ERROR(TryAdoptInto(adoption_queue, self_ds.GetBag()))
      .With(arolla::python::SetPyErrFromStatus);
  RETURN_IF_ERROR(self_ds.AppendToList(items.WithBag(self_ds.GetBag())))
      .With([&](absl::Status status) {
        return arolla::python::SetPyErrFromStatus(
            KodaErrorCausedByIncompatibleSchemaError(
                std::move(status), self_ds.GetBag(), items.GetBag(), self_ds));
      });
  Py_RETURN_NONE;
}

PyObject* absl_nullable PyDataSlice_pop(PyObject* self,
                                        PyObject* const* py_args,
                                        Py_ssize_t nargs,
                                        PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor parser(FastcallArgParser(
      /*pos_only_n=*/1, /*optional_positional_only=*/true,
      /*parse_kwargs=*/false, {}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  std::optional<DataSlice> res;
  DataSlice self_ds = UnsafeDataSliceRef(self);
  PyObject* py_index;
  if ((py_index = args.pos_only_args[0]) != nullptr) {
    ASSIGN_OR_RETURN(auto index, DataSliceFromPyValueNoAdoption(py_index),
                     arolla::python::SetPyErrFromStatus(_));
    ASSIGN_OR_RETURN(res, self_ds.PopFromList(index),
                     arolla::python::SetPyErrFromStatus(_));
  } else {
    ASSIGN_OR_RETURN(res, self_ds.PopFromList(),
                     arolla::python::SetPyErrFromStatus(_));
  }
  return WrapPyDataSlice(std::move(*res));
}

PyObject* absl_nullable PyDataSlice_clear(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  RETURN_IF_ERROR(UnsafeDataSliceRef(self).ClearDictOrList())
      .With(arolla::python::SetPyErrFromStatus);
  Py_RETURN_NONE;
}

PyObject* absl_nullable PyDataSlice_get_shape(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyJaggedShape(ds.GetShape());
}

PyObject* absl_nullable PyDataSlice_get_schema(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(ds.GetSchema());
}

PyObject* absl_nullable PyDataSlice_is_list_schema(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsListSchema()));
}

PyObject* absl_nullable PyDataSlice_is_entity_schema(PyObject* self,
                                                     PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsEntitySchema()));
}

PyObject* absl_nullable PyDataSlice_is_struct_schema(PyObject* self,
                                                     PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsStructSchema()));
}

PyObject* absl_nullable PyDataSlice_is_dict_schema(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsDictSchema()));
}

PyObject* absl_nullable PyDataSlice_is_named_schema(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsNamedSchema()));
}

PyObject* absl_nullable PyDataSlice_get_schema_name(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  ASSIGN_OR_RETURN(auto res, koladata::ops::GetSchemaName(ds),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataSlice_is_dict(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsDict()));
}

PyObject* absl_nullable PyDataSlice_is_list(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsList()));
}

PyObject* absl_nullable PyDataSlice_is_entity(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsEntity()));
}

PyObject* absl_nullable PyDataSlice_is_primitive_schema(PyObject* self,
                                                        PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsPrimitiveSchema()));
}

PyObject* absl_nullable PyDataSlice_internal_is_itemid_schema(PyObject* self,
                                                              PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsItemIdSchema()));
}

PyObject* absl_nullable PyDataSlice_is_empty(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(AsMask(ds.IsEmpty()));
}

PyObject* absl_nullable PyDataSlice_is_mutable(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  const auto& db = ds.GetBag();
  return WrapPyDataSlice(AsMask(db != nullptr && db->IsMutable()));
}

PyObject* absl_nullable PyDataSlice_freeze_bag(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  return WrapPyDataSlice(ds.FreezeBag());
}


PyObject* absl_nullable PyDataSlice_set_schema(PyObject* self,
                                               PyObject* schema) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  const auto& ds = UnsafeDataSliceRef(self);
  auto schema_ds = UnwrapDataSlice(schema, "schema");
  if (schema_ds == nullptr) {
    return nullptr;
  }
  ASSIGN_OR_RETURN(auto res, ds.SetSchema(*schema_ds),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataSlice_embed_schema(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  auto& self_ds = UnsafeDataSliceRef(self);
  ASSIGN_OR_RETURN(auto res, self_ds.EmbedSchema(),
                   arolla::python::SetPyErrFromStatus(_));
  return WrapPyDataSlice(std::move(res));
}

PyObject* absl_nullable PyDataSlice_dir_impl(PyObject* self,
                                             PyObject* const* py_args,
                                             Py_ssize_t nargs,
                                             PyObject* py_kwnames) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  static const absl::NoDestructor parser(FastcallArgParser(
      /*pos_only_n=*/0, /*parse_kwargs=*/false, {"intersection"}));
  FastcallArgParser::Args args;
  if (!parser->Parse(py_args, nargs, py_kwnames, args)) {
    return nullptr;
  }
  DataSlice::OnAttrNamesMismatch on_mismatch;
  PyObject* py_intersection = args.kw_only_args["intersection"];
  if (py_intersection == nullptr || py_intersection == Py_None) {
    on_mismatch = DataSlice::OnAttrNamesMismatch::kError;
  } else if (PyBool_Check(py_intersection)) {
    on_mismatch = PyObject_IsTrue(py_intersection)
                      ? DataSlice::OnAttrNamesMismatch::kIntersection
                      : DataSlice::OnAttrNamesMismatch::kUnion;
  } else {
    PyErr_Format(PyExc_TypeError,
                 "dir() expected bool for `intersection`, got: %s",
                 Py_TYPE(py_intersection)->tp_name);
    return nullptr;
  }
  auto result = UnsafeDataSliceRef(self).GetAttrNames(on_mismatch);
  if (!result.ok()) {
    if (arolla::GetPayload<DataSlice::AttrNamesMismatchError>(
            result.status()) != nullptr) {
      result = absl::InvalidArgumentError(
          "dir() cannot determine attribute names because objects "
          "have different attributes. Please specify intersection= "
          "explicitly.");
    }
    return arolla::python::SetPyErrFromStatus(result.status());
  }
  DataSlice::AttrNamesSet attr_names = *std::move(result);
  auto attr_name_list =
      arolla::python::PyObjectPtr::Own(PyList_New(/*len=*/attr_names.size()));
  int i = 0;
  for (const auto& attr_name : attr_names) {
    PyObject* py_attr_name =
        PyUnicode_DecodeUTF8(attr_name.data(), attr_name.size(), nullptr);
    if (py_attr_name == nullptr) {
      return nullptr;
    }
    PyList_SetItem(attr_name_list.get(), i++, py_attr_name);
  }
  return attr_name_list.release();
}

PyObject* absl_nullable PyDataSlice_format(PyObject* self, PyObject* arg) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  Py_ssize_t size;
  const char* format_spec = PyUnicode_AsUTF8AndSize(arg, &size);
  if (format_spec == nullptr) {
    return nullptr;
  }
  if (size == 0) {
    return PyDataSlice_str(self);
  }
  ASSIGN_OR_RETURN(
      auto placeholder,
      fstring::ToDataSlicePlaceholder(UnsafeDataSliceRef(self),
                                      absl::string_view(format_spec, size)),
      arolla::python::SetPyErrFromStatus(_));
  return PyUnicode_FromStringAndSize(
      placeholder.c_str(), static_cast<Py_ssize_t>(placeholder.size()));
}

PyObject* absl_nullable PyDataSlice_unspecified(PyTypeObject*, PyObject*) {
  auto unspecified = UnspecifiedDataSlice();
  return WrapPyDataSlice(std::move(unspecified));
}

PyObject* absl_nullable PyDataSlice_debug_repr(PyObject* self, PyObject*) {
  arolla::python::DCheckPyGIL();
  arolla::python::PyCancellationScope cancellation_scope;
  std::string debug_repr =
      DataSliceRepr(UnsafeDataSliceRef(self),
                    ReprOption{.max_expr_quote_len = static_cast<size_t>(-1),
                               .show_present_count = true});
  return PyUnicode_FromStringAndSize(
      debug_repr.c_str(), static_cast<Py_ssize_t>(debug_repr.size()));
}

PyMethodDef kPyDataSlice_methods[] = {
    {"get_bag", PyDataSlice_get_bag, METH_NOARGS,
     "get_bag($self, /)\n"
     "--\n\n"
     "Returns the attached DataBag."},
    {"has_bag", PyDataSlice_has_bag, METH_NOARGS,
     "has_bag($self, /)\n"
     "--\n\n"
     "Returns `present` if DataSlice `ds` has a DataBag attached."},
    {"with_bag", PyDataSlice_with_bag, METH_O,
     "with_bag($self, bag, /)\n"
     "--\n\n"
     "Returns a copy of DataSlice with DataBag `db`."},
    {"no_bag", PyDataSlice_no_bag, METH_NOARGS,
     "no_bag($self, /)\n"
     "--\n\n"
     "Returns a copy of DataSlice without DataBag."},
    {"from_vals", (PyCFunction)PyDataSlice_from_vals,
     METH_CLASS | METH_FASTCALL | METH_KEYWORDS,
     "from_vals($type, x, /, schema=None)\n"
     "--\n\n"
     R"""(Returns a DataSlice created from `x`.

If `schema` is set, that schema is used, otherwise the schema is inferred from
`x`.

Args:
  x: a Python value or a DataSlice. If it is a (nested) Python list or tuple,
    a multidimensional DataSlice is created.
  schema: schema DataItem to set. If `x` is already a DataSlice, this will
    cast it to the given schema.
)"""},
    {"_unspecified", (PyCFunction)PyDataSlice_unspecified,
     METH_CLASS | METH_NOARGS,
     "_unspecified($type, /)\n"
     "--\n\n"
     "Returns an UNSPECIFIED with DataSlice QType."},
    {"_to_py_impl", (PyCFunction)PyDataSlice_to_py,
     METH_FASTCALL | METH_KEYWORDS,
     "_to_py_impl($self, /, *, max_depth=-1, "
     "include_missing_attrs=True, output_class=None, dict_factory=None, "
     "obj_factory=None)\n"
     "--\n\n"
     "Returns a Python object equivalent to this DataSlice.\n"},
    {"internal_as_py", PyDataSlice_internal_as_py, METH_NOARGS,
     "internal_as_py($self, /)\n"
     "--\n\n"
     "Returns a Python object equivalent to this DataSlice.\n"
     "\n"
     "If the values in this DataSlice represent objects, then the returned "
     "python\nstructure will contain DataItems.\n"},
    {"internal_as_arolla_value", PyDataSlice_internal_as_arolla_value,
     METH_NOARGS,
     "internal_as_arolla_value($self, /)\n"
     "--\n\n"
     "Converts primitive DataSlice / DataItem into an equivalent Arolla "
     "value."},
    {"internal_as_dense_array", PyDataSlice_internal_as_dense_array,
     METH_NOARGS,
     "internal_as_dense_array($self, /)\n"
     "--\n\n"
     "Converts primitive DataSlice to an Arolla DenseArray with appropriate "
     "qtype."},
    {"_to_proto", (PyCFunction)PyDataSlice_to_proto, METH_FASTCALL,
     "_to_proto($self, message_class, /)\n"
     "--\n\n"
     "Converts this DataSlice to a proto message or list of proto messages."},
    {"get_shape", PyDataSlice_get_shape, METH_NOARGS,
     "get_shape($self, /)\n"
     "--\n\n"
     "Returns the shape of the DataSlice."},
    {"get_schema", PyDataSlice_get_schema, METH_NOARGS,
     "get_schema($self, /)\n"
     "--\n\n"
     "Returns a schema DataItem with type information about this DataSlice."},
    {"is_list_schema", PyDataSlice_is_list_schema, METH_NOARGS,
     "is_list_schema($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice is a List Schema."},
    {"is_entity_schema", PyDataSlice_is_entity_schema, METH_NOARGS,
     "is_entity_schema($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice represents an Entity Schema."},
    {"is_struct_schema", PyDataSlice_is_struct_schema, METH_NOARGS,
     "is_struct_schema($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice represents a Struct Schema."},
    {"is_dict", PyDataSlice_is_dict, METH_NOARGS,
     "is_dict($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice has Dict schema or contains only "
     "dicts."},
    {"is_list", PyDataSlice_is_list, METH_NOARGS,
     "is_list($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice has List schema or contains only "
     "lists."},
    {"is_entity", PyDataSlice_is_entity, METH_NOARGS,
     "is_entity($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice has Entity schema or contains only "
     "entities."},
    {"is_dict_schema", PyDataSlice_is_dict_schema, METH_NOARGS,
     "is_dict_schema($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice is a Dict Schema."},
    {"is_named_schema", PyDataSlice_is_named_schema, METH_NOARGS,
     "is_named_schema($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice is a named Schema."},
    {"get_schema_name", PyDataSlice_get_schema_name, METH_NOARGS,
     "get_schema_name($self, /)\n"
     "--\n\n"
     "Returns the name of the named Schema, or missing string otherwise."},
    {"is_primitive_schema", PyDataSlice_is_primitive_schema, METH_NOARGS,
     "is_primitive_schema($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice is a primitive (scalar) Schema."},
    {"internal_is_itemid_schema", PyDataSlice_internal_is_itemid_schema,
     METH_NOARGS,
     "internal_is_itemid_schema($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice is ITEMID Schema."},
    {"is_empty", PyDataSlice_is_empty, METH_NOARGS,
     "is_empty($self, /)\n"
     "--\n\n"
     "Returns present iff this DataSlice is empty."},
    {"is_mutable", PyDataSlice_is_mutable, METH_NOARGS,
     "is_mutable($self, /)\n"
     "--\n\n"
     "Returns present iff the attached DataBag is mutable."},
    {"freeze_bag", PyDataSlice_freeze_bag, METH_NOARGS,
     "freeze_bag($self, /)\n"
     "--\n\n"
     "Returns a frozen DataSlice equivalent to `self`."},
    {"set_schema", PyDataSlice_set_schema, METH_O,
     "set_schema($self, schema, /)\n"
     "--\n\n"
     R"""(Returns a copy of DataSlice with the provided `schema`.

If `schema` has a different DataBag than the DataSlice, `schema` is merged into
the DataBag of the DataSlice. See kd.set_schema for more details.

Args:
  schema: schema DataSlice to set.
Returns:
  DataSlice with the provided `schema`.
)"""},
    {"get_keys", PyDataSlice_get_keys, METH_NOARGS,
     "get_keys($self, /)\n"
     "--\n\n"
     "Returns keys of all dicts in this DataSlice."},
    {"get_attr", (PyCFunction)PyDataSlice_get_attr,
     METH_FASTCALL | METH_KEYWORDS,
     "get_attr($self, attr_name, /, default=None)\n"
     "--\n\n"
     "Gets attribute `attr_name` where missing items are filled from "
     "`default`.\n\n"
     "Args:\n"
     "  attr_name: name of the attribute to get.\n"
     "  default: optional default value to fill missing items.\n"
     "           Note that this value can be fully omitted."},
    {"set_attr", (PyCFunction)PyDataSlice_set_attr,
     METH_FASTCALL | METH_KEYWORDS,
     "set_attr($self, attr_name, value, /, overwrite_schema=False)\n"
     "--\n\n"
     R"""(Sets an attribute `attr_name` to `value`.

Requires DataSlice to have a mutable DataBag attached. Compared to
`__setattr__`, it allows overwriting the schema for attribute `attr_name` when
`overwrite_schema` is True. Additionally, it allows `attr_name` to be a
non-Python-identifier (e.g. "123-f", "5", "%#$", etc.). `attr_name` still has to
be a valid UTF-8 unicode.

Args:
  attr_name: UTF-8 unicode representing the attribute name.
  value: new value for attribute `attr_name`.
  overwrite_schema: if True, schema for attribute is always updated.
)"""},
    {"set_attrs", (PyCFunction)PyDataSlice_set_attrs,
     METH_FASTCALL | METH_KEYWORDS,
     "set_attrs($self, /, *, overwrite_schema=False, **attrs)\n"
     "--\n\n"
     R"""(Sets multiple attributes on an object / entity.

Args:
  overwrite_schema: (bool) overwrite schema if attribute schema is missing or
    incompatible.
  **attrs: attribute values that are converted to DataSlices with DataBag
    adoption.
)"""},
    {"set_metadata", (PyCFunction)PyDataSlice_set_metadata,
     METH_FASTCALL | METH_KEYWORDS,
     "set_metadata($self, /, **attrs)\n"
     "--\n\n"
     "Mutably sets metadata attributes on the schema DataSlice."},
    {"append", (PyCFunction)PyDataSlice_append, METH_FASTCALL,
     "append($self, value, /)\n"
     "--\n\n"
     "Append a value to each list in this DataSlice"},
    {"pop", (PyCFunction)PyDataSlice_pop, METH_FASTCALL | METH_KEYWORDS,
     "pop($self, index=-1, /)\n"
     "--\n\n"
     "Pop a value from each list in this DataSlice"},
    {"clear", PyDataSlice_clear, METH_NOARGS,
     "clear($self, /)\n"
     "--\n\n"
     "Clears all dicts or lists in this DataSlice"},
    {"embed_schema", PyDataSlice_embed_schema, METH_NOARGS,
     "embed_schema($self, /)\n"
     "--\n\n"
     R"""(Returns a DataSlice with OBJECT schema.

* For primitives no data change is done.
* For Entities schema is stored as '__schema__' attribute.
* Embedding Entities requires a DataSlice to be associated with a DataBag.
)"""},
    {"_dir_impl", (PyCFunction)PyDataSlice_dir_impl,
     METH_FASTCALL | METH_KEYWORDS,
     "_dir_impl($self, /, *, intersection=None)\n"
     "--\n\n"
     R"""(Returns a sorted list of unique attribute names of this DataSlice.

Used internally by kd.dir and __dir__.

Args:
  intersection: If True, the intersection of all object attributes is returned.
    If False, the union is returned. If not specified, raises an error if
    objects have different attributes.

Returns:
  A list of unique attributes sorted by alphabetical order.
)"""},
    {"__format__", (PyCFunction)PyDataSlice_format, METH_O,
     "__format__($self, format_spec, /)\n"
     "--\n\n"
     "Returns a format representation with a special support for non empty "
     "specification.\n\nDataSlice will be replaced with base64 encoded "
     "DataSlice.\nMust be used with kd.fstr or kde.fstr."},
    {"_debug_repr", PyDataSlice_debug_repr, METH_NOARGS,
     "_debug_repr($self, /)\n"
     "--\n\n"
     "Returns a string representation of the DataSlice for debugging "
     "purposes."},
    {nullptr}, /* sentinel */
};

// NOTE: Used to optimize the GetAttr by calling GenericGetAttr only if it is a
// method.
absl::flat_hash_set<absl::string_view>&
PyDataSlice_GetReservedAttrsWithoutLeadingUnderscore() {
  static absl::NoDestructor<absl::flat_hash_set<absl::string_view>> methods(
      []() {
        absl::flat_hash_set<absl::string_view> res;
        PyTypeObject* type = PyDataSlice_Type();
        while (type != nullptr) {
          const PyMethodDef* method = type->tp_methods;
          for (; method->ml_name != nullptr; ++method) {
            if (method->ml_name[0] != '_') {
              res.emplace(method->ml_name);
            }
          }
          const PyGetSetDef* getter = type->tp_getset;
          if (getter != nullptr) {
            for (; getter->name != nullptr; ++getter) {
              if (getter->name[0] != '_') {
                res.emplace(getter->name);
              }
            }
          }
          type = type->tp_base;
        }
        return res;
      }());
  return *methods;
}

PyObject* PyDataSlice_richcompare_not_implemented(PyObject* self,
                                                  PyObject* /*other*/,
                                                  int /*op*/) {
  // NOTE: Python documentation recommends returning NotImplemented, instead of
  // raising an Error, because then Python runtime tries to find other type's
  // richcompare method to compare it with. Given that we overwrite these magic
  // methods in Python and just erase QValue's (base class) richcompare method,
  // raising TypeError here to prevent Python's interpretation of
  // NotImplemented, is justified.
  PyErr_SetString(PyExc_TypeError,
                  "RichCompare methods are overwritten in Python");
  return nullptr;
}

Py_hash_t PyDataSlice_hash(PyObject* self) {
  arolla::python::DCheckPyGIL();
  const auto& ds = UnsafeDataSliceRef(self);
  if (!ds.is_item()) {
    return PyObject_HashNotImplemented(self);
  }
  return ds.item().VisitValue([&](auto&& value) -> Py_hash_t {
    using T = std::decay_t<decltype(value)>;
    if constexpr (std::is_same_v<T, MissingValue>) {
      return -2;
    } else if constexpr (std::is_same_v<T, bool>) {
      return value ? 1 : 0;
    } else if constexpr (std::is_same_v<T, int32_t>) {
      return arolla::python::PyHashInt64(value);
    } else if constexpr (std::is_same_v<T, int64_t>) {
      return arolla::python::PyHashInt64(value);
    } else if constexpr (std::is_same_v<T, float>) {
      return arolla::python::PyHashDouble(value);
    } else if constexpr (std::is_same_v<T, double>) {
      return arolla::python::PyHashDouble(value);
    } else if constexpr (std::is_same_v<T, arolla::Bytes>) {
      return arolla::python::PyHashBytes(value);
    } else if constexpr (std::is_same_v<T, arolla::Text>) {
      return arolla::python::PyHashUtf8(value);
    } else {
      // NOTE: -1 is reserved for an error, so we map it to -2.
      Py_hash_t hash_val = absl::HashOf(value);
      return hash_val == -1 ? -2 : hash_val;
    }
  });
}

PyGetSetDef kPyDataSlice_getset[] = {
    {nullptr}, /* sentinel */
};

PyTypeObject* absl_nullable g_py_data_slice_type = nullptr;  // Never freed.

void PyDataSlice_dealloc(PyObject* self) {
  arolla::python::DCheckPyGIL();
  PyTypeObject* tp = Py_TYPE(self);
  DCHECK(tp->tp_flags & Py_TPFLAGS_HEAPTYPE);
  auto* self_qvalue = reinterpret_cast<arolla::python::PyQValueObject*>(self);
  auto& typed_value = self_qvalue->fields.typed_value;
  if (!arolla::UnsafeResetIfNotUnique(typed_value) &&
      typed_value.GetType() == arolla::GetQType<DataSlice>() &&
      IsCheapToDestroyDataSlice(typed_value.UnsafeAs<DataSlice>())) {
    if (self_qvalue->weakrefs != nullptr) {
      PyObject_ClearWeakRefs(self);
    }
    [[maybe_unused]] arolla::TypedValue dropped = std::move(typed_value);
  }
  DCHECK(g_py_data_slice_type != nullptr);
  g_py_data_slice_type->tp_base->tp_dealloc(self);
  Py_DECREF(tp);
}

// Creates and initializes PyTypeObject for Python DataSlice class.
// Returns a new reference, or nullptr and sets a Python exception on failure.
PyTypeObject* absl_nullable CreatePyDataSliceType() {
  arolla::python::DCheckPyGIL();
  auto py_qvalue_type = arolla::python::PyObjectPtr::Own(
      reinterpret_cast<PyObject*>(arolla::python::PyQValueType()));
  if (py_qvalue_type == nullptr) {
    return nullptr;
  }
  PyType_Slot slots[] = {
      {Py_tp_base, py_qvalue_type.get()},
      {Py_tp_dealloc, (void*)PyDataSlice_dealloc},
      {Py_tp_getattro, (void*)PyDataSlice_getattro},
      {Py_tp_setattro, (void*)PyDataSlice_setattro},
      {Py_tp_methods, kPyDataSlice_methods},
      {Py_tp_getset, kPyDataSlice_getset},
      {Py_tp_richcompare, (void*)PyDataSlice_richcompare_not_implemented},
      {Py_tp_hash, (void*)PyDataSlice_hash},
      {Py_tp_str, (void*)PyDataSlice_str},
      {Py_mp_subscript, (void*)PyDataSlice_subscript},
      {Py_mp_ass_subscript, (void*)PyDataSlice_ass_subscript},
      {0, nullptr},
  };

  PyType_Spec spec = {
      .name = "koladata.types.data_slice.DataSlice",
      .flags = (Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE),
      .slots = slots,
  };

  auto qvalue_subtype =
      arolla::python::PyObjectPtr::Own(PyType_FromSpec(&spec));
  if (qvalue_subtype == nullptr) {
    return nullptr;
  }
  // NOTE: Registering the DataSlice base class specialization by QType, so that
  // we can have a fallback for subclasses in unit tests for which we do not
  // need to register all QValue specializations, but still require this not to
  // be just a QValue.
  if (!arolla::python::RegisterPyQValueSpecializationByQType(
          arolla::GetQType<DataSlice>(), qvalue_subtype.get())) {
    return nullptr;
  }
  return reinterpret_cast<PyTypeObject*>(qvalue_subtype.release());
}

}  // namespace

bool InitPyDataSliceType() {
  arolla::python::DCheckPyGIL();
  if (g_py_data_slice_type == nullptr) {
    g_py_data_slice_type = CreatePyDataSliceType();
  }
  return g_py_data_slice_type != nullptr;
}

PyTypeObject* absl_nonnull PyDataSlice_Type() {
  arolla::python::DCheckPyGIL();
  CHECK(g_py_data_slice_type != nullptr)
      << "InitPyDataSliceType() has not been called";
  return g_py_data_slice_type;
}

// data_slice_py_ext module methods
PyObject* absl_nullable PyDataSliceModule_is_compliant_attr_name(
    PyObject* /*module*/, PyObject* attr_name) {
  arolla::python::DCheckPyGIL();
  Py_ssize_t size;
  const char* attr_name_ptr = PyUnicode_AsUTF8AndSize(attr_name, &size);
  if (attr_name_ptr == nullptr) {
    return nullptr;
  }
  auto attr_name_view = absl::string_view(attr_name_ptr, size);
  return PyBool_FromLong(IsCompliantAttrName(attr_name_view));
}

PyObject* absl_nullable PyDataSliceModule_register_reserved_class_method_name(
    PyObject* /*module*/, PyObject* method_name) {
  arolla::python::DCheckPyGIL();
  if (!PyUnicode_Check(method_name)) {
    PyErr_SetString(PyExc_TypeError, "method name must be a string");
    return nullptr;
  }
  Py_ssize_t size;
  const char* method_name_ptr = PyUnicode_AsUTF8AndSize(method_name, &size);
  if (method_name_ptr == nullptr) {
    return nullptr;
  }
  auto method_name_view = absl::string_view(method_name_ptr, size);
  if (size == 0 || method_name_view[0] != '_') {
    PyDataSlice_GetReservedAttrsWithoutLeadingUnderscore().insert(
        method_name_view);
  }
  Py_RETURN_NONE;
}

PyObject* absl_nullable PyDataSliceModule_get_reserved_attrs(
    PyObject* /*module*/, PyObject* /*py_args*/) {
  arolla::python::DCheckPyGIL();
  const absl::flat_hash_set<absl::string_view>& attrs =
      PyDataSlice_GetReservedAttrsWithoutLeadingUnderscore();
  // We create a new FrozenSet, and are thus allowed to PySet_Add to it before
  // exposing it to other code.
  auto py_set = arolla::python::PyObjectPtr::Own(PyFrozenSet_New(nullptr));
  for (const auto& attr : attrs) {
    // We have to own the string in case of insertion failure. Unlike
    // PyList_New, PySet_New does not 'steal' ownership of the item reference.
    auto py_attr = arolla::python::PyObjectPtr::Own(
        PyUnicode_FromStringAndSize(attr.data(), attr.size()));
    if (PySet_Add(py_set.get(), py_attr.get()) == -1) {
      return nullptr;
    }
  }
  return py_set.release();
}

bool IsCheapToDestroyDataSlice(const DataSlice& ds) noexcept {
  // 256 KiB matches tcmalloc's `kMaxSize` per-allocation cutoff between
  // lock-free per-CPU/thread caches and the global PageHeap.
  constexpr size_t kMaxCheapDestroyBytes = 256 * 1024;
  if (!UnsafeIsUnique(ds)) {
    return true;
  }
  if (const DataBagPtr& db = ds.GetBag();
      db != nullptr && arolla::UnsafeIsUnique(db)) {
    return false;
  }
  if (ds.is_item()) {
    return ds.item().VisitValue([&]<class T>(const T& v) noexcept {
      if constexpr (std::is_same_v<T, arolla::expr::ExprQuote>) {
        return false;
      } else if constexpr (std::is_same_v<T, arolla::Text>) {
        return v.view().size() <= kMaxCheapDestroyBytes;
      } else if constexpr (std::is_same_v<T, arolla::Bytes>) {
        return v.size() <= kMaxCheapDestroyBytes;
      } else {
        return true;
      }
    });
  }
  const internal::DataSliceImpl& impl = ds.slice();
  if (!internal::UnsafeIsUnique(impl)) {
    return true;
  }
  // Bounds `types_buffer` (<= 256 KiB) and presence bitmaps (<= 32 KiB),
  // including for `Unit` (`VoidBuffer::memory_usage() == 0`).
  if (impl.size() > kMaxCheapDestroyBytes) {
    return false;
  }
  bool is_cheap = true;
  impl.VisitValues([&]<class T>(const arolla::DenseArray<T>& array) noexcept {
    if constexpr (std::is_same_v<T, arolla::expr::ExprQuote>) {
      is_cheap = false;
    } else if (array.values.memory_usage() > kMaxCheapDestroyBytes) {
      is_cheap = false;
    }
  });
  return is_cheap;
}

}  // namespace koladata::python
