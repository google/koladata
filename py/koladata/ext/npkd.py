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

"""Tools for Numpy <-> Koda interoperability."""

from arolla import arolla as _arolla
from arolla.experimental import numpy_conversion as _numpy_conversion
from koladata import kd as _kd
import numpy as _np

_kdi = _kd.eager

_DATA_SLICE_ONE = _kd.item(1)


# TODO: Use `shape.sizes()` once it's available.
def _get_uniform_shape(ds: _kd.types.DataSlice) -> list[int] | None:
  shape = ds.get_shape()
  shape_py = []
  for d in range(shape.rank()):
    dim_size = _kd.shapes.dim_sizes(shape, d)
    collapsed_dim_size = (
        0 if dim_size.get_size() == 0 else _kd.collapse(dim_size).to_py()
    )
    if collapsed_dim_size is None:
      return None
    shape_py.append(collapsed_dim_size)
  return shape_py


def to_array(ds: _kd.types.DataSlice) -> _np.ndarray:
  """Converts a DataSlice to a numpy array."""
  if not ds.get_dtype().is_empty():
    res = _numpy_conversion.as_numpy_array(ds.internal_as_dense_array())
  else:
    # TODO: pass `dtype=np.object_` here. Otherwise, a mix of e.g.
    # int and string will be coerced into string.
    res = _np.array(ds.internal_as_py())
  shape_py = _get_uniform_shape(ds)
  if shape_py is None:
    raise ValueError(
        'DataSlice has non-uniform shape. Please flatten it first.'
    )
  return _np.reshape(res, shape_py)


def from_array(arr: _np.ndarray) -> _kd.types.DataSlice:
  """Converts a numpy array to a DataSlice.

  If `arr` is a numpy masked array (np.ma.MaskedArray), masked positions are
  converted to missing values in the resulting DataSlice.

  Args:
    arr: A numpy ndarray that is possibly masked.

  Returns:
    A DataSlice with the same shape and values as `arr`. Masked positions
    become missing values.
  """

  # TODO: treat string/bytes in the same way as other primitives.
  if (
      arr.dtype == _np.object_
      or _np.issubdtype(arr.dtype, _np.str_)
      or _np.issubdtype(arr.dtype, _np.bytes_)
  ):
    return _kdi.from_py(list(arr), from_dim=1, schema=None)

  # NOTE: Converting Numpy Array of integers to signed version as Arolla might
  # not support unsigned integer in the long-term.
  if _np.issubdtype(arr.dtype, _np.integer) and not _np.issubdtype(
      arr.dtype, _np.signedinteger
  ):
    if _np.isdtype(arr.dtype, _np.uint8) or _np.isdtype(arr.dtype, _np.uint16):
      arr = arr.astype(_np.int32)
    else:
      # NOTE: Values larger than max int64 will be overflown, which is
      # consistent with the rest of Koda (e.g. from_proto).
      arr = arr.astype(_np.int64)

  flat = arr.flatten()
  if isinstance(arr, _np.ma.MaskedArray) and arr.mask is not _np.ma.nomask:
    # Build a sparse array `da`: only pass the present (non-masked) values,
    # along with their indices and the total size.
    mask_flat = _np.ma.getmaskarray(flat)
    present_ids = _np.where(~mask_flat)[0]
    present_values = _np.asarray(flat.data[present_ids])
    da = _arolla.dense_array(present_values, ids=present_ids, size=len(flat))
  else:
    da = _arolla.dense_array(flat)
  return _kd.slice(da).reshape(arr.shape)


# Two following functions get_indices_from_ds and reshape_based_on_indices
# can be considered as a way of encoding/decoding a multi-dimensional DataSlice
#  into a one-dimensional DataFrame and back.
# One can view them as a reversible operation:
# reshape_based_on_indices(ds.flatten(), get_indices_from_ds(ds)) == ds.


def get_elements_indices_from_ds(ds: _kd.types.DataSlice) -> list[_np.ndarray]:
  """Returns a list of np arrays representing the DataSlice's indices.

  You can consider this as a n-dimensional coordinates of the items, p.ex. for a
  two-dimensional DataSlice:

  [[a, b],
   [],
   [c, d]] -> [[0, 0, 2, 2], [0, 1, 0, 1]]

   Let's explain this:
   - 'a' is in the first row and first column, its coordinates are (0, 0)
   - 'b' is in the first row and second column, its coordinates are (0, 1)
   - 'c' is in the third row and first column, its coordinates are (2, 0)
   - 'd' is in the third row and second column, its coordinates are (2, 1)

  if we write first y-coordinates, then x-coordinates, we get the following:
  [[0, 0, 2, 2], [0, 1, 0, 1]]

  The following conditions are satisfied:
  - result is always a two-dimensional array;
  - number of rows of the result equals the dimensionality of the input;
  - each row of the result has the same length and it corresponds to the total
  number of items in the DataSlice.

  Args:
    ds: DataSlice to get indices for.

  Returns:
    list of np arrays representing the DataSlice's elements indices.
  """
  ds_shape = ds.get_shape()
  index_cols = []
  for d in range(ds.get_ndim()):
    value = _kdi.index(
        _kdi.expand_to_shape(_DATA_SLICE_ONE, ds_shape[: d + 1])
    ).expand_to(ds)
    index_cols.append(
        _numpy_conversion.as_numpy_array(value.internal_as_dense_array())
    )
  return index_cols


def reshape_based_on_indices(
    ds: _kd.types.DataSlice,
    indices: list[_np.ndarray],
    *,
    shape_prefix: _kd.types.JaggedShape | None = None,
) -> _kd.types.DataSlice:
  """Reshapes a DataSlice corresponding to the given indices.

  Inverse operation to get_elements_indices_from_ds.

  Let's explain this based on the following example:

  ds: [a, b, c, d]
  indices: [[0, 0, 2, 2], [0, 1, 0, 1]]
  result: [[a, b], [], [c, d]]

  Indices represent y- and x-coordinates of the items in the DataSlice.
  - 'a': according to the indices, its coordinates are (0, 0) (first element
  from the first and second row of indices conrrespondingly);
  it will be placed in the first row and first column of the result;
  - 'b': its coordinates are (0, 1); it will be placed in the first row and
  second column of the result;
  - 'c': its coordinates are (2, 0); it will be placed in the third row and
  first column of the result;
  - 'd': its coordinates are (2, 1); it will be placed in the third row and
  second column of the result.

  With `shape_prefix`, leading dimensions are fixed instead of inferred:

  ds: [a, b]
  indices: [[0, 0], [1, 0]]
  shape_prefix: kd.shapes.new(3)
  result: [[b, a], [], []]

  The result DataSlice will have the same number of items as the original
  DataSlice. Its dimensionality will be equal to the number of rows in the
  indices.

  Args:
    ds: DataSlice to reshape; can only be 1D.
    indices: list of np arrays representing the DataSlice's indices; it has to
      be a list of one-dimensional non-negative integer arrays without duplicate
      coordinates, where each row has equal number of elements corresponding to
      the number of items in the DataSlice.
    shape_prefix: optional JaggedShape fixing the first `shape_prefix.rank()`
      dimensions of the result (`shape_prefix.rank() <= len(indices)`),
      preserving trailing empty groups and ragged structure. Any remaining
      dimensions are inferred from the maximum index plus one (or 0 if empty).
      Passing a full-rank shape (`shape_prefix.rank() == len(indices)`) fixes
      every dimension, giving exact shape reconstruction.

  Returns:
    DataSlice reshaped based on the given indices.
  """
  if ds.get_ndim() != 1:
    raise ValueError('Only 1D DataSlice is supported.')
  if not indices:
    raise ValueError('Indices must not be empty.')
  if shape_prefix is not None and shape_prefix.rank() > len(indices):
    raise ValueError(
        f'shape_prefix rank ({shape_prefix.rank()}) must not exceed the number'
        f' of index dimensions ({len(indices)}).'
    )
  index_slices = []
  for index_dimension in indices:
    if len(index_dimension.shape) != 1:
      raise ValueError('Indices must be a list of one-dimensional arrays.')
    if index_dimension.shape[0] != ds.get_size():
      raise ValueError(
          'Index rows must have the same length as the DataSlice.'
          f' Got {index_dimension.shape} instead of {ds.get_size()}.'
      )
    if index_dimension.size == 0:
      # Empty arrays (e.g. np.array([]) or empty pandas indexes) often have
      # non-integer default dtypes.
      index_slices.append(_kdi.slice([], _kdi.INT64))
      continue
    if _np.ma.is_masked(index_dimension):
      raise ValueError('Indices must not contain masked values.')
    if index_dimension.dtype.kind not in ('i', 'u'):
      raise ValueError(
          f'Indices must have integer dtype, got {index_dimension.dtype}.'
      )
    if _np.any(index_dimension < 0):
      raise ValueError('Indices must be non-negative.')
    # Use >= because the resulting dimension size (index + 1) must fit in int64.
    if _np.any(index_dimension >= _np.iinfo(_np.int64).max):
      raise ValueError('Indices exceed int64 range.')
    index_slices.append(_kdi.slice(_arolla.dense_array_int64(index_dimension)))

  # Let's make this more efficient when/if necessary.
  # Build a trie of nested dicts mapping each coordinate tuple to its position
  # in `ds`: {index_0 -> {index_1 -> {... -> {index_n -> pos}}}}.
  # Storing positions (0..len(ds)-1) rather than values keeps every inserted
  # entry present, so duplicate coordinates are detected even when `ds` contains
  # missing values.
  db = _kdi.mutable_bag()
  trie_schema = _kdi.INT64
  for _ in index_slices:
    trie_schema = db.dict_schema(_kdi.INT64, trie_schema)
  trie_root = db.dict(schema=trie_schema)

  trie_row = trie_root.repeat(ds.get_size())
  for index in index_slices[:-1]:
    # Assign a fresh child dict per row; for shared keys the last write wins.
    trie_row[index] = db.dict_like(
        trie_row, schema=trie_row.get_schema().get_value_schema()
    )
    trie_row = trie_row[index]
  trie_row[index_slices[-1]] = _kdi.range(ds.get_size())

  # Unpack the trie one dimension at a time into a ragged DataSlice of
  # positions in `ds`, with missing values at unreferenced coordinates.
  level = trie_root
  for d in range(len(indices)):
    # Missing for empty or missing groups.
    max_key = _kdi.agg_max(level.get_keys())
    if shape_prefix is not None and d < shape_prefix.rank():
      # dim_sizes is flat 1D; reshape it to match `level` (shape_prefix[:d]).
      num_children = _kdi.shapes.dim_sizes(shape_prefix, d).reshape_as(level)
      if _kdi.any(max_key >= num_children):
        raise ValueError(
            f'Index out of bounds at dimension {d} for'
            f' shape_prefix {shape_prefix}.'
        )
    else:
      num_children = (max_key + 1) | 0
    level = level[_kdi.range(num_children)]

  # Every coordinate is in [0, num_children) and stored a present position, so
  # a smaller count means two rows collided and one overwrote the other.
  positions = level
  if _kdi.count(positions) != ds.get_size():
    raise ValueError('Indices must not contain duplicates.')

  return _kdi.take(ds, positions)
