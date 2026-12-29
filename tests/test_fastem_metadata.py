"""Check section discovery without opening a TIFF or connecting to Render."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from scripted_render_pipeline.importer.fastem_mipmapper import (
    CORRECTIONS_DIR,
    METADATA_FILENAME,
    FASTEM_Mipmapper,
)


class SectionMetadataTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.section = Path(directory.name) / "project" / "section"
        self.corrected = self.section / CORRECTIONS_DIR
        self.corrected.mkdir(parents=True)
        self.filename = "001_002_0.tiff"
        for directory in (self.section, self.corrected):
            (directory / self.filename).touch()
        self.metadata = {"pixel_size": 12}
        (self.section / METADATA_FILENAME).write_text(json.dumps(self.metadata))

    def test_raw_stack_reads_its_own_metadata(self):
        mapper = FASTEM_Mipmapper(self.section)
        (row,) = mapper.find_files()
        self.assertEqual(row[0], self.section / self.filename)
        self.assertEqual(row[4], self.metadata)
        self.assertFalse(row[-1])

    def test_corrected_files_use_parent_metadata_and_local_positions(self):
        (self.corrected / "positions.txt").write_text(
            f"header\n{self.filename} at 10, 20\n"
        )
        mapper = FASTEM_Mipmapper(self.corrected, use_positions=True)
        (row,) = mapper.find_files()
        self.assertEqual(row[0], self.corrected / self.filename)
        self.assertEqual(row[1:4], ("project", "section", 0))
        self.assertEqual(row[4], self.metadata)
        self.assertEqual(row[5], {self.filename: [10, 20]})
        self.assertTrue(row[-1])

    def test_stale_copy_does_not_override_section_metadata(self):
        (self.corrected / METADATA_FILENAME).write_text('{"pixel_size": 42}')
        mapper = FASTEM_Mipmapper(self.corrected)
        (row,) = mapper.find_files()
        self.assertEqual(row[4], self.metadata)

    def test_missing_metadata_reports_the_section_path(self):
        metadata_file = self.section / METADATA_FILENAME
        metadata_file.unlink()
        mapper = FASTEM_Mipmapper(self.corrected)
        with self.assertRaises(FileNotFoundError) as error:
            list(mapper.find_files())
        self.assertEqual(Path(error.exception.filename), metadata_file)
