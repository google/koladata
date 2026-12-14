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
#include "py/koladata/base/py_conversions/py_container_factory.h"

#include <Python.h>

#include <cstddef>
#include <utility>

#include "absl/base/no_destructor.h"
#include "absl/base/nullability.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "py/arolla/py_utils/py_utils.h"
#include "py/koladata/base/py_conversions/dataclasses_util.h"

namespace koladata::python {
namespace {

using ::arolla::python::PyObjectPtr;
using ::arolla::python::TypeError;

constexpr absl::string_view kInvalidSlotError =
    "slot passed to Build must be the result of Preallocate()";

absl::Status PopulateDict(PyObject* absl_nonnull dict,
                          absl::Span<PyObject* absl_nonnull const> keys,
                          absl::Span<const PyObjectPtr absl_nonnull> values) {
  for (size_t i = 0; i < keys.size(); ++i) {
    if (PyDict_SetItem(dict, keys[i], values[i].get()) < 0) {
      return arolla::python::StatusWithRawPyErr(
          absl::StatusCode::kInternal, "could not set an item in a dict");
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<PyObjectPtr> MakeDict(
    absl::Span<PyObject* absl_nonnull const> keys,
    absl::Span<const PyObjectPtr absl_nonnull> values) {
  PyObjectPtr dict = PyObjectPtr::Own(PyDict_New());
  if (dict == nullptr) {
    return arolla::python::StatusWithRawPyErr(absl::StatusCode::kInternal,
                                              "could not create a new dict");
  }
  RETURN_IF_ERROR(PopulateDict(dict.get(), keys, values));
  return dict;
}

absl::StatusOr<PyObjectPtr> AllocateTypeInstance(PyObject* absl_nonnull cls) {
  // The empty tuple is a singleton in CPython.
  static PyObject* empty_tuple = PyTuple_New(0);
  auto* type = reinterpret_cast<PyTypeObject*>(cls);
  PyObjectPtr instance =
      PyObjectPtr::Own(type->tp_new(type, empty_tuple, nullptr));
  if (instance == nullptr) {
    return arolla::python::StatusWithRawPyErr(
        absl::StatusCode::kInvalidArgument,
        absl::StrCat("could not allocate an instance of ", type->tp_name));
  }
  return instance;
}

// If `type_or_alias` is a generic alias (`types.GenericAlias` or
// `typing._GenericAlias`, e.g. `list[int]`, `typing.Tuple[int, ...]`), returns
// its `__origin__`; otherwise returns a new reference to `type_or_alias`
// itself.
absl::StatusOr<PyObjectPtr> DecayGenericAlias(
    PyObject* absl_nonnull type_or_alias) {
  arolla::python::DCheckPyGIL();
  // Generic aliases (`types.GenericAlias`, `typing._GenericAlias`) are not
  // `type` objects, so actual classes can return early here.
  if (PyType_Check(type_or_alias)) {
    return PyObjectPtr::NewRef(type_or_alias);
  }
  static PyObject* origin_attr = PyUnicode_InternFromString("__origin__");
  PyObject* origin = nullptr;
  int res = PyObject_GetOptionalAttr(type_or_alias, origin_attr, &origin);
  if (res < 0) {
    return arolla::python::StatusWithRawPyErr(absl::StatusCode::kInternal,
                                              "could not get __origin__");
  }
  return res == 1 ? PyObjectPtr::Own(origin)
                  : PyObjectPtr::NewRef(type_or_alias);
}

// Returns true if `target_class` decays to `tuple`. Anything else is treated as
// `list`: callers validate `target_class` via `dataclasses_util` beforehand,
// and all other supported sequence annotations (`None`, `list`, `list[T]`,
// `collections.abc.Sequence[T]`, etc.) materialize as `list`.
// TODO: Consider validating `target_class` directly here instead
// of relying on validation in `dataclasses_util`.
absl::StatusOr<bool> IsTupleTargetClass(PyObject* absl_nullable target_class) {
  if (target_class == nullptr || Py_IsNone(target_class)) {
    return false;
  }
  ASSIGN_OR_RETURN(PyObjectPtr decayed_class, DecayGenericAlias(target_class));
  return decayed_class.get() == reinterpret_cast<PyObject*>(&PyTuple_Type);
}

absl::Status CheckKeysAndValuesSize(
    absl::Span<PyObject* absl_nonnull const> keys,
    absl::Span<const PyObjectPtr absl_nonnull> values) {
  if (keys.size() != values.size()) {
    return absl::InternalError("keys and values must have the same size");
  }
  return absl::OkStatus();
}

// Plain `dict`; allocated with `PyDict_New` and populated in place with
// `PyDict_SetItem`.
class DictFactory final : public PyKeyValueFactory {
 public:
  DictFactory() : PyKeyValueFactory(/*requires_string_keys=*/false) {}

  absl::StatusOr<PyObjectPtr absl_nullable> Preallocate() const final {
    arolla::python::DCheckPyGIL();
    return MakeDict({}, {});
  }

  absl::Status Build(
      PyObjectPtr absl_nullable& slot,
      absl::Span<PyObject* absl_nonnull const> keys,
      absl::Span<const PyObjectPtr absl_nonnull> values) const final {
    arolla::python::DCheckPyGIL();
    RETURN_IF_ERROR(CheckKeysAndValuesSize(keys, values));
    if (slot != nullptr) {
      if (!PyDict_CheckExact(slot.get())) {
        return absl::InternalError(kInvalidSlotError);
      }
      return PopulateDict(slot.get(), keys, values);
    }
    ASSIGN_OR_RETURN(slot, MakeDict(keys, values));
    return absl::OkStatus();
  }
};

// `types.SimpleNamespace`; allocated with `tp_new` and populated directly via
// its instance `__dict__`.
class SimpleNamespaceFactory final : public PyKeyValueFactory {
 public:
  explicit SimpleNamespaceFactory(PyObjectPtr cls)
      : PyKeyValueFactory(/*requires_string_keys=*/true),
        cls_(std::move(cls)) {}

  absl::StatusOr<PyObjectPtr absl_nullable> Preallocate() const final {
    arolla::python::DCheckPyGIL();
    return AllocateTypeInstance(cls_.get());
  }

  absl::Status Build(
      PyObjectPtr absl_nullable& slot,
      absl::Span<PyObject* absl_nonnull const> keys,
      absl::Span<const PyObjectPtr absl_nonnull> values) const final {
    arolla::python::DCheckPyGIL();
    RETURN_IF_ERROR(CheckKeysAndValuesSize(keys, values));
    if (slot == nullptr) {
      ASSIGN_OR_RETURN(slot, AllocateTypeInstance(cls_.get()));
    } else if (!Py_IS_TYPE(slot.get(),
                           reinterpret_cast<PyTypeObject*>(cls_.get()))) {
      return absl::InternalError(kInvalidSlotError);
    }
    PyObjectPtr ns_dict =
        PyObjectPtr::Own(PyObject_GenericGetDict(slot.get(), nullptr));
    if (ns_dict == nullptr) {
      return arolla::python::StatusWithRawPyErr(
          absl::StatusCode::kInternal,
          "could not get __dict__ from SimpleNamespace");
    }
    for (size_t i = 0; i < keys.size(); ++i) {
      if (!PyUnicode_Check(keys[i])) {
        return TypeError(
            "keys must be strings when passed as keyword arguments");
      }
      if (PyDict_SetItem(ns_dict.get(), keys[i], values[i].get()) < 0) {
        return arolla::python::StatusWithRawPyErr(
            absl::StatusCode::kInternal,
            "could not set attribute on SimpleNamespace");
      }
    }
    return absl::OkStatus();
  }

 private:
  PyObjectPtr cls_;
};

}  // namespace

absl::StatusOr<PyObjectPtr absl_nullable> PreallocatePySequence(
    PyObject* absl_nullable target_class) {
  arolla::python::DCheckPyGIL();
  ASSIGN_OR_RETURN(bool is_tuple, IsTupleTargetClass(target_class));
  if (is_tuple) {
    return nullptr;
  }
  PyObjectPtr list = PyObjectPtr::Own(PyList_New(0));
  if (list == nullptr) {
    return arolla::python::StatusWithRawPyErr(absl::StatusCode::kInternal,
                                              "could not create a new list");
  }
  return list;
}

absl::Status BuildPySequence(PyObjectPtr absl_nullable& slot,
                             PyObject* absl_nullable target_class,
                             absl::Span<const PyObjectPtr absl_nonnull> items) {
  arolla::python::DCheckPyGIL();
  ASSIGN_OR_RETURN(bool is_tuple, IsTupleTargetClass(target_class));
  if (is_tuple) {
    if (slot != nullptr) {
      return absl::InternalError(kInvalidSlotError);
    }
    PyObjectPtr tuple = PyObjectPtr::Own(PyTuple_New(items.size()));
    if (tuple == nullptr) {
      return arolla::python::StatusWithRawPyErr(absl::StatusCode::kInternal,
                                                "could not create a new tuple");
    }
    for (size_t i = 0; i < items.size(); ++i) {
      PyTuple_SET_ITEM(tuple.get(), i, Py_NewRef(items[i].get()));
    }
    slot = std::move(tuple);
    return absl::OkStatus();
  }
  // Slow path for circular references: populate the pre-allocated list.
  if (slot != nullptr) {
    if (!PyList_CheckExact(slot.get())) {
      return absl::InternalError(kInvalidSlotError);
    }
    for (const PyObjectPtr& item : items) {
      if (PyList_Append(slot.get(), item.get()) < 0) {
        return arolla::python::StatusWithRawPyErr(
            absl::StatusCode::kInternal, "could not append an item to a list");
      }
    }
    return absl::OkStatus();
  }
  // Fast path for no circular references: allocate and fill slots directly.
  PyObjectPtr list = PyObjectPtr::Own(PyList_New(items.size()));
  if (list == nullptr) {
    return arolla::python::StatusWithRawPyErr(absl::StatusCode::kInternal,
                                              "could not create a new list");
  }
  for (size_t i = 0; i < items.size(); ++i) {
    PyList_SET_ITEM(list.get(), i, Py_NewRef(items[i].get()));
  }
  slot = std::move(list);
  return absl::OkStatus();
}

const PyKeyValueFactory* absl_nonnull PyKeyValueFactory::Dict() {
  static const absl::NoDestructor<DictFactory> kFactory;
  return kFactory.get();
}

absl::StatusOr<const PyKeyValueFactory* absl_nonnull>
PyKeyValueFactory::SimpleNamespace() {
  arolla::python::DCheckPyGIL();
  ASSIGN_OR_RETURN(PyObject * simple_namespace_type, GetSimpleNamespaceType());
  static absl::NoDestructor<SimpleNamespaceFactory> factory(
      PyObjectPtr::NewRef(simple_namespace_type));
  return factory.get();
}

}  // namespace koladata::python
