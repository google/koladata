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

import builtins
import contextlib
import errno
import io
import os
from unittest import mock

from absl.testing import absltest
from absl.testing import parameterized
from koladata.file_io import fs_implementation
from koladata.file_io import fs_interface


class FsImplementationTest(parameterized.TestCase):

  @parameterized.named_parameters(
      ('FileSystemInteraction', fs_implementation.FileSystemInteraction()),
  )
  def test_interactions_with_file_system(
      self, fs: fs_interface.FileSystemInterface
  ):
    test_dir = self.create_tempdir().full_path

    # Test existence.
    self.assertTrue(fs.exists(test_dir))
    self.assertFalse(fs.exists(os.path.join(test_dir, 'file.txt')))
    self.assertFalse(fs.exists(os.path.join(test_dir, 'subdir')))

    # Open and write/read a file.
    with fs.open(os.path.join(test_dir, 'file.txt'), 'w') as f:
      f.write('test_content')
    self.assertTrue(fs.exists(os.path.join(test_dir, 'file.txt')))
    with fs.open(os.path.join(test_dir, 'file.txt'), 'r') as f:
      self.assertEqual(f.read(), 'test_content')

    # Create a directory.
    fs.make_dirs(os.path.join(test_dir, 'subdir'))
    self.assertTrue(fs.exists(os.path.join(test_dir, 'subdir')))

    # Test is_dir.
    self.assertTrue(fs.is_dir(test_dir))
    self.assertTrue(fs.is_dir(os.path.join(test_dir, 'subdir')))
    self.assertFalse(fs.is_dir(os.path.join(test_dir, 'file.txt')))
    self.assertFalse(fs.is_dir(os.path.join(test_dir, 'non_existent_dir')))

    # Globbing.
    self.assertEqual(
        set(fs.glob(os.path.join(test_dir, '*'))),
        {os.path.join(test_dir, 'file.txt'), os.path.join(test_dir, 'subdir')},
    )
    self.assertEqual(set(fs.glob(os.path.join(test_dir, 'subdir', '*'))), set())

    # Remove a file.
    fs.remove(os.path.join(test_dir, 'file.txt'))
    self.assertFalse(fs.exists(os.path.join(test_dir, 'file.txt')))

    # Renaming: file-to-file.
    test_dir = self.create_tempdir().full_path
    with fs.open(os.path.join(test_dir, 'file.txt'), 'w') as f:
      f.write('test_content')
    # Case 1: overwrite=False, destination does not exist.
    fs.rename(
        os.path.join(test_dir, 'file.txt'),
        os.path.join(test_dir, 'renamed_file.txt'),
    )
    self.assertTrue(fs.exists(os.path.join(test_dir, 'renamed_file.txt')))
    self.assertFalse(fs.exists(os.path.join(test_dir, 'file.txt')))
    with fs.open(os.path.join(test_dir, 'file.txt'), 'w') as f:
      f.write('new_content')
    # Case 2: overwrite=False, destination already exists.
    with self.assertRaises(Exception):
      fs.rename(
          os.path.join(test_dir, 'file.txt'),
          os.path.join(test_dir, 'renamed_file.txt'),
          # Overwrite is False by default.
      )
    # Case 3: overwrite=True, destination already exists.
    fs.rename(
        os.path.join(test_dir, 'file.txt'),
        os.path.join(test_dir, 'renamed_file.txt'),
        overwrite=True,
    )
    with fs.open(os.path.join(test_dir, 'renamed_file.txt'), 'r') as f:
      self.assertEqual(f.read(), 'new_content')
    self.assertFalse(fs.exists(os.path.join(test_dir, 'file.txt')))
    # Case 4: overwrite=True, destination does not exist.
    fs.rename(
        os.path.join(test_dir, 'renamed_file.txt'),
        os.path.join(test_dir, 'file.txt'),
        overwrite=True,
    )
    with fs.open(os.path.join(test_dir, 'file.txt'), 'r') as f:
      self.assertEqual(f.read(), 'new_content')
    self.assertFalse(fs.exists(os.path.join(test_dir, 'renamed_file.txt')))

    # Renaming: directory-to-directory.
    fs.make_dirs(os.path.join(test_dir, 'subdir'))
    # Case 1: overwrite=False, destination does not exist.
    fs.rename(
        os.path.join(test_dir, 'subdir'),
        os.path.join(test_dir, 'renamed_subdir'),
    )
    self.assertTrue(fs.exists(os.path.join(test_dir, 'renamed_subdir')))
    self.assertFalse(fs.exists(os.path.join(test_dir, 'subdir')))
    fs.make_dirs(os.path.join(test_dir, 'subdir'))
    # Case 2: overwrite=False, destination already exists.
    with self.assertRaises(Exception):
      fs.rename(
          os.path.join(test_dir, 'subdir'),
          os.path.join(test_dir, 'renamed_subdir'),
          # Overwrite is False by default.
      )
    # Case 3: overwrite=True, destination already exists.
    fs.rename(
        os.path.join(test_dir, 'subdir'),
        os.path.join(test_dir, 'renamed_subdir'),
        overwrite=True,
    )
    self.assertTrue(fs.exists(os.path.join(test_dir, 'renamed_subdir')))
    self.assertFalse(fs.exists(os.path.join(test_dir, 'subdir')))
    # Case 4: overwrite=True, destination does not exist.
    fs.rename(
        os.path.join(test_dir, 'renamed_subdir'),
        os.path.join(test_dir, 'subdir'),
        overwrite=True,
    )
    self.assertTrue(fs.exists(os.path.join(test_dir, 'subdir')))
    self.assertFalse(fs.exists(os.path.join(test_dir, 'renamed_subdir')))

  @parameterized.named_parameters(
      ('FileSystemInteraction', fs_implementation.FileSystemInteraction()),
  )
  def test_make_dirs_permissions(self, fs: fs_interface.FileSystemInterface):
    test_dir = self.create_tempdir().full_path

    # Not group-writable (0o750).
    old_umask = os.umask(0o027)
    try:
      subdir_no_group = os.path.join(test_dir, 'no_group')
      fs.make_dirs(subdir_no_group)
      self.assertEqual(os.stat(subdir_no_group).st_mode & 0o777, 0o750)

      # Group-writable (0o770).
      os.umask(0o007)
      subdir_group = os.path.join(test_dir, 'group')
      fs.make_dirs(subdir_group)
      self.assertEqual(os.stat(subdir_group).st_mode & 0o777, 0o770)
    finally:
      os.umask(old_umask)

  @parameterized.named_parameters(
      ('FileSystemInteraction', fs_implementation.FileSystemInteraction()),
  )
  def test_stat_walk_and_bulk_operations(
      self, fs: fs_interface.FileSystemInterface
  ):
    test_dir = self.create_tempdir().full_path
    sub_dir = os.path.join(test_dir, 'sub')
    nested_child = os.path.join(test_dir, 'x', 'y', 'z')
    nested_parent = os.path.join(test_dir, 'x', 'y')
    self.assertEmpty(
        fs.bulk_make_dirs([sub_dir, nested_child, nested_parent])
    )
    self.assertTrue(fs.exists(sub_dir))
    self.assertTrue(fs.exists(nested_child))
    self.assertEmpty(
        fs.bulk_remove(
            [nested_child, nested_parent, os.path.join(test_dir, 'x')]
        )
    )

    f1 = os.path.join(test_dir, 'a.txt')
    f2 = os.path.join(sub_dir, 'b.txt')
    missing = os.path.join(test_dir, 'missing.txt')
    self.assertEmpty(fs.bulk_write({f1: b'hello', f2: b'world'}))

    # Per-path errors in bulk_make_dirs and bulk_write (e.g., file vs dir
    # conflict or missing parent directory).
    make_dir_errors = fs.bulk_make_dirs([f1, os.path.join(test_dir, 'ok_dir')])
    self.assertEqual(set(make_dir_errors.keys()), {f1})
    self.assertIsInstance(make_dir_errors[f1], str)
    self.assertNotEmpty(make_dir_errors[f1])
    self.assertTrue(fs.is_dir(os.path.join(test_dir, 'ok_dir')))
    fs.remove(os.path.join(test_dir, 'ok_dir'))

    bad_write_path = os.path.join(test_dir, 'no_such_dir', 'c.txt')
    write_errors = fs.bulk_write({f1: b'hello', bad_write_path: b'fail'})
    self.assertEqual(set(write_errors.keys()), {bad_write_path})
    self.assertIsInstance(write_errors[bad_write_path], str)
    self.assertNotEmpty(write_errors[bad_write_path])

    bulk_stats = fs.bulk_stat([f1, sub_dir, missing])
    self.assertCountEqual(bulk_stats.keys(), [f1, sub_dir, missing])
    self.assertIsNone(bulk_stats[f1].error)
    self.assertFalse(bulk_stats[f1].not_found)
    self.assertFalse(bulk_stats[f1].is_dir)
    self.assertGreater(bulk_stats[f1].mtime_ns, 0)
    self.assertEqual(bulk_stats[f1].size, 5)
    self.assertIsNone(bulk_stats[sub_dir].error)
    self.assertFalse(bulk_stats[sub_dir].not_found)
    self.assertTrue(bulk_stats[sub_dir].is_dir)
    self.assertIsInstance(bulk_stats[missing].error, str)
    self.assertNotEmpty(bulk_stats[missing].error)
    self.assertTrue(bulk_stats[missing].not_found)
    self.assertFalse(bulk_stats[missing].is_dir)
    self.assertEqual(bulk_stats[missing].mtime_ns, 0)
    self.assertEqual(bulk_stats[missing].size, 0)

    walked = {
        dirpath: (sorted(dirnames), sorted(filenames))
        for dirpath, dirnames, filenames in fs.walk(test_dir)
    }
    self.assertEqual(
        walked,
        {
            test_dir: (['sub'], ['a.txt']),
            sub_dir: ([], ['b.txt']),
        },
    )
    self.assertEmpty(list(fs.walk(os.path.join(test_dir, 'non_existent'))))

    # Pass parent `sub_dir` before child `f2` to verify child-before-parent
    # deletion ordering, and include `missing` to verify per-path errors.
    remove_errors = fs.bulk_remove([f1, sub_dir, f2, missing])
    self.assertEqual(set(remove_errors.keys()), {missing})
    self.assertIsInstance(remove_errors[missing], str)
    self.assertNotEmpty(remove_errors[missing])
    self.assertFalse(fs.exists(f1))
    self.assertFalse(fs.exists(f2))
    self.assertFalse(fs.exists(sub_dir))

  def test_file_system_interaction_walk_excludes_non_regular_files(self):
    fs = fs_implementation.FileSystemInteraction()
    test_dir = self.create_tempdir().full_path
    regular_file = os.path.join(test_dir, 'regular.txt')
    self.assertEmpty(fs.bulk_write({regular_file: b'ok'}))
    os.mkfifo(os.path.join(test_dir, 'pipe.fifo'))
    os.symlink(
        os.path.join(test_dir, 'nonexistent_target'),
        os.path.join(test_dir, 'broken_link'),
    )

    walked = {
        dirpath: (sorted(dirnames), sorted(filenames))
        for dirpath, dirnames, filenames in fs.walk(test_dir)
    }
    self.assertEqual(walked, {test_dir: ([], ['regular.txt'])})

  @parameterized.named_parameters(
      ('write_error', False),
      ('close_error', True),
  )
  def test_bulk_write_removes_partial_file_on_write_or_close_error(
      self, fail_on_close: bool
  ):
    fs = fs_implementation.FileSystemInteraction()
    filepath = os.path.join(self.create_tempdir().full_path, 'out.bin')
    enospc = OSError(errno.ENOSPC, 'No space left on device')
    real_open = builtins.open

    class _ErrorFile:

      def __init__(self, real_file):
        self._real_file = real_file

      def __enter__(self):
        return self

      def write(self, data):
        if not fail_on_close:
          raise enospc
        return self._real_file.write(data)

      def __exit__(self, exc_type, exc_val, exc_tb):
        self._real_file.close()
        if fail_on_close and exc_type is None:
          raise enospc
        return False

    def fake_open(*args, **kwargs):
      return _ErrorFile(real_open(*args, **kwargs))

    with mock.patch.object(
        builtins, 'open', side_effect=fake_open, autospec=True
    ):
      errors = fs.bulk_write({filepath: b'payload'})

    self.assertEqual(set(errors.keys()), {filepath})
    self.assertIn('No space left on device', errors[filepath])
    self.assertFalse(os.path.exists(filepath))

  def test_bulk_write_does_not_remove_existing_file_when_open_fails(self):
    fs = fs_implementation.FileSystemInteraction()
    test_dir = self.create_tempdir().full_path
    ok_file = os.path.join(test_dir, 'ok.txt')
    existing_file = os.path.join(test_dir, 'keep.txt')
    with open(existing_file, 'wb') as f:
      f.write(b'keep_me')
    real_open = builtins.open

    def fake_open(path, *args, **kwargs):
      if path == existing_file:
        raise PermissionError(errno.EACCES, 'Permission denied')
      return real_open(path, *args, **kwargs)

    with mock.patch.object(
        builtins, 'open', side_effect=fake_open, autospec=True
    ):
      # Write a succeeding file first to verify the `opened` guard resets
      # per iteration and does not unlink `existing_file` when open() fails.
      errors = fs.bulk_write({ok_file: b'ok', existing_file: b'overwrite'})

    self.assertEqual(set(errors.keys()), {existing_file})
    self.assertNotIn('cleanup failed', errors[existing_file])
    with open(ok_file, 'rb') as f:
      self.assertEqual(f.read(), b'ok')
    with open(existing_file, 'rb') as f:
      self.assertEqual(f.read(), b'keep_me')

  def test_bulk_write_does_not_remove_existing_directory(self):
    fs = fs_implementation.FileSystemInteraction()
    existing_dir = os.path.join(self.create_tempdir().full_path, 'existing_dir')
    os.mkdir(existing_dir)

    errors = fs.bulk_write({existing_dir: b'data'})

    self.assertEqual(set(errors.keys()), {existing_dir})
    self.assertNotIn('cleanup failed', errors[existing_dir])
    self.assertTrue(os.path.isdir(existing_dir))

  @parameterized.named_parameters(
      (
          'cleanup_os_error',
          PermissionError('Read-only file system'),
          'cleanup failed: Read-only file system',
      ),
      (
          'cleanup_file_not_found',
          FileNotFoundError('Already removed'),
          None,
      ),
  )
  def test_bulk_write_preserves_write_error_on_cleanup_error(
      self, cleanup_error: OSError, expected_cleanup_msg: str | None
  ):
    fs = fs_implementation.FileSystemInteraction()
    filepath = os.path.join(self.create_tempdir().full_path, 'out.bin')
    fake_file = mock.create_autospec(io.BufferedWriter, instance=True)
    fake_file.__enter__.return_value = fake_file
    fake_file.write.side_effect = OSError(
        errno.ENOSPC, 'No space left on device'
    )

    with (
        mock.patch.object(
            builtins, 'open', return_value=fake_file, autospec=True
        ),
        mock.patch.object(
            os, 'remove', side_effect=cleanup_error, autospec=True
        ),
    ):
      errors = fs.bulk_write({filepath: b'abc'})

    self.assertEqual(set(errors.keys()), {filepath})
    self.assertIn('No space left on device', errors[filepath])
    if expected_cleanup_msg is not None:
      self.assertIn(expected_cleanup_msg, errors[filepath])
    else:
      self.assertNotIn('cleanup failed', errors[filepath])

  @parameterized.named_parameters(
      ('FileSystemInteraction', fs_implementation.FileSystemInteraction()),
  )
  def test_bulk_stat_not_found_vs_other_errors(
      self, fs: fs_interface.FileSystemInterface
  ):
    test_dir = self.create_tempdir().full_path
    existing = os.path.join(test_dir, 'existing.txt')
    missing = os.path.join(test_dir, 'missing.txt')
    under_file = os.path.join(existing, 'child.txt')
    denied = os.path.join(test_dir, 'denied.txt')
    with open(existing, 'wb') as f:
      f.write(b'ok')

    with contextlib.ExitStack() as stack:
      if isinstance(fs, fs_implementation.FileSystemInteraction):
        real_stat = os.stat

        def fake_stat(path, *args, **kwargs):
          if path == denied:
            raise PermissionError(errno.EACCES, 'Permission denied', path)
          return real_stat(path, *args, **kwargs)

        stack.enter_context(
            mock.patch.object(os, 'stat', side_effect=fake_stat, autospec=True)
        )
      stats = fs.bulk_stat([existing, missing, under_file, denied])

    self.assertIsNone(stats[existing].error)
    self.assertFalse(stats[existing].not_found)
    self.assertEqual(stats[existing].size, 2)

    self.assertNotEmpty(stats[missing].error)
    self.assertTrue(stats[missing].not_found)

    self.assertNotEmpty(stats[under_file].error)
    self.assertTrue(stats[under_file].not_found)

    self.assertNotEmpty(stats[denied].error)
    self.assertFalse(stats[denied].not_found)


if __name__ == '__main__':
  absltest.main()
