import os
import gzip
import json
import shutil
import tempfile
from datetime import datetime, timedelta
from typing import List, cast
from unittest import TestCase
from unittest.mock import patch

from shub_workflow.utils.contexts import script_args
from shub_workflow.script import SpiderName
from shub_workflow.issuer import (
    IssuerScriptWithSCJobInput,
    IssuerScriptWithFileSystemInput,
    IssuerItem,
    ItemId,
    InputSource,
    Source,
)


# --------------------------------------------------------------------------- #
# Fakes for the Scrapy Cloud / spider-loader / filesystem boundary            #
# --------------------------------------------------------------------------- #

# spiders visible to the (patched) SpiderLoader; set per test.
FAKE_SPIDERS: dict = {}


class FakeBaseSpider:
    canonical_name = None
    seeds_fields = ()


def make_spider(name: str, canonical=None):
    return type(name, (FakeBaseSpider,), {"canonical_name": canonical})


class FakeSpiderLoader:
    def __init__(self, settings=None):
        pass

    def list(self):
        return list(FAKE_SPIDERS)

    def load(self, name):
        return FAKE_SPIDERS[name]


class FakeItems:
    def __init__(self, records):
        self._records = records

    def iter(self):
        return iter(self._records)


class FakeJob:
    def __init__(self, records, metadata=None, key="999/1/1"):
        self.items = FakeItems(records)
        self.metadata = metadata or {}
        self.key = key


class FakeFSHelper:
    """Minimal fshelper: serves configured input files (as gzip) and records fs side effects."""

    def __init__(self):
        self.files: dict = {}   # fname -> list of records
        self.removed: List[str] = []
        self.moved: List = []

    def exists(self, path):
        return False

    def list_path(self, prefix):
        return [f for f in self.files if f.startswith(prefix)]

    def list_folder(self, prefix):
        return self.list_path(prefix)

    def download_file(self, src, dst=None):
        dst = dst or os.path.basename(src)
        with gzip.open(dst, "wt") as w:
            for rec in self.files[src]:
                w.write(json.dumps(rec) + "\n")

    def rm_file(self, path):
        self.removed.append(path)

    def mv_file(self, src, dst):
        self.moved.append((src, dst))


class MyItem(IssuerItem):
    url: str


def issued_items(issuer):
    """All items currently enqueued for output (before any flush)."""
    out = []
    for _slot, sources in issuer.items_queue.items():
        for _source, by_id in sources.items():
            out.extend(by_id.values())
    return out


# --------------------------------------------------------------------------- #
# Test issuers                                                                #
# --------------------------------------------------------------------------- #


class RecordingSCIssuer(IssuerScriptWithSCJobInput[MyItem]):
    output_folder = "out"

    def __init__(self):
        super().__init__()
        self.written: List = []   # (destfile, [items])
        self.events: List = []    # ordered "process"/"post"/"write" markers

    def build_item_id(self, item) -> ItemId:
        return ItemId(item["url"])

    def process_item(self, item, input_source):
        self.events.append(("process", item["url"]))
        super().process_item(item, input_source)

    def post_process_input_items(self, spider_job, args):
        self.events.append(("post", None))

    def write_items_file(self, items, destfile) -> int:
        items = list(items)
        self.events.append(("write", len(items)))
        self.written.append((destfile, items))
        return len(items)


class ExplodingSCIssuer(RecordingSCIssuer):
    explode_input_items = "items"


class ConservingSCIssuer(RecordingSCIssuer):
    set_item_source = False


class PerJobFlushSCIssuer(RecordingSCIssuer):
    flush_on_each_input = True


class RotatingSCIssuer(IssuerScriptWithSCJobInput[MyItem]):
    output_folder = "out"

    def build_item_id(self, item) -> ItemId:
        return ItemId(item["url"])


class MergeSCIssuer(IssuerScriptWithSCJobInput[MyItem]):
    """Accumulate-then-merge delivery pattern: one merged record per job."""

    output_folder = "out"
    dedupe = False
    flush_on_each_input = True

    def __init__(self):
        super().__init__()
        self._acc: List = []
        self.written: List = []

    def build_item_id(self, item) -> ItemId:
        return ItemId("null")

    def process_item(self, item, input_source):
        self._acc.append(item)

    def post_process_input_items(self, spider_job, args):
        merged = {"url": "merged", "source": "s", "input_source": args[0]["key"], "count": len(self._acc)}
        merged["id"] = ItemId("merged")
        self.issue_item(cast(MyItem, merged))
        self._acc = []

    def write_items_file(self, items, destfile) -> int:
        items = list(items)
        self.written.append((destfile, items))
        return len(items)


class RecordingFSIssuer(IssuerScriptWithFileSystemInput[MyItem]):
    input_folder = "in"
    output_folder = "out"

    def __init__(self):
        super().__init__()
        self.written: List = []

    def init_fshelper(self):
        return FakeFSHelper()

    def build_item_id(self, item) -> ItemId:
        return ItemId(item["url"])

    def write_items_file(self, items, destfile) -> int:
        items = list(items)
        self.written.append((destfile, items))
        return len(items)


class ExplodingFSIssuer(RecordingFSIssuer):
    explode_input_items = "items"


def sc_args(spidername="a", canonical=None, key="999/1/1"):
    canonical = canonical or spidername
    spidercls = FAKE_SPIDERS.get(spidername) or make_spider("FakeBaseSpider")
    jdict = {"key": key, "spider_args": {}}
    return jdict, SpiderName(spidername), SpiderName(canonical), spidercls


class IssuerTestBase(TestCase):
    def setUp(self):
        os.environ["SH_APIKEY"] = "ffff"
        os.environ["PROJECT_ID"] = "999"
        global FAKE_SPIDERS
        FAKE_SPIDERS = {"a": make_spider("FakeBaseSpider")}
        # Start shared patches here (not as class decorators): class-level @patch decorators do not apply to
        # subclass test methods, so setUp is the reliable place to make them cover every test.
        for target in (
            patch("shub_workflow.script.BaseScript.get_sc_project_settings", new=lambda _: {}),
            patch("shub_workflow.script.SpiderLoader", new=FakeSpiderLoader),
        ):
            target.start()
            self.addCleanup(target.stop)
        self._cwd = os.getcwd()
        self._tmp = tempfile.mkdtemp()
        os.chdir(self._tmp)   # keep the livedup.bloom file and the on-disk SqliteDict queue out of the repo,
        #                       isolated per test (the queue is created in cwd, cleaned by tearDown's rmtree)

    def tearDown(self):
        os.chdir(self._cwd)
        shutil.rmtree(self._tmp, ignore_errors=True)

    def make(self, cls, argv):
        with script_args(argv):
            return cls()


# --------------------------------------------------------------------------- #
# explode_input_record (pure)                                                 #
# --------------------------------------------------------------------------- #


class ExplodeInputRecordTest(IssuerTestBase):
    def test_no_explode_returns_record_as_single_item(self):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])
        rec = {"url": "u1"}
        self.assertEqual(issuer.explode_input_record(rec), [rec])

    def test_explode_selects_the_list(self):
        issuer = self.make(ExplodingSCIssuer, ["spider:a"])
        rec = {"items": [{"url": "u1"}, {"url": "u2"}]}
        self.assertEqual(issuer.explode_input_record(rec), [{"url": "u1"}, {"url": "u2"}])

    def test_explode_missing_path_returns_empty(self):
        issuer = self.make(ExplodingSCIssuer, ["spider:a"])
        self.assertEqual(issuer.explode_input_record({"other": 1}), [])

    def test_explode_nested_jmespath(self):
        FAKE_SPIDERS["a"] = make_spider("FakeBaseSpider")

        class NestedIssuer(RecordingSCIssuer):
            explode_input_items = "data.images"

        issuer = self.make(NestedIssuer, ["spider:a"])
        rec = {"data": {"images": [{"url": "u1"}, {"url": "u2"}, {"url": "u3"}]}}
        self.assertEqual(len(issuer.explode_input_record(rec)), 3)


# --------------------------------------------------------------------------- #
# IssuerScriptWithSCJobInput.process_input                                     #
# --------------------------------------------------------------------------- #


@patch("shub_workflow.script.BaseScript.add_job_tags")
class SCJobInputProcessInputTest(IssuerTestBase):
    def test_basic_issue_and_source_stamped(self, _tags):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])
        records = [{"url": "u1"}, {"url": "u2"}]
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records)):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="canonA"))
        items = issued_items(issuer)
        self.assertEqual(sorted(i["url"] for i in items), ["u1", "u2"])
        # set_item_source default True -> source stamped with the scanned canonical name
        self.assertEqual({i["source"] for i in items}, {"canonA"})
        self.assertEqual({i["input_source"] for i in items}, {"999/1/1"})

    def test_dedup_within_run(self, _tags):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])
        records = [{"url": "dup"}, {"url": "dup"}, {"url": "unique"}]
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records)):
            issuer.process_input(InputSource("999/1/1"), sc_args())
        items = issued_items(issuer)
        self.assertEqual(sorted(i["url"] for i in items), ["dup", "unique"])
        self.assertEqual(issuer.stats.get_value("urls/dupes"), 1)

    def test_set_item_source_false_conserves_source(self, _tags):
        issuer = self.make(ConservingSCIssuer, ["spider:a"])
        records = [{"url": "u1", "source": "upstream"}]
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records)):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="canonA"))
        self.assertEqual(issued_items(issuer)[0]["source"], "upstream")

    def test_explode_input_items(self, _tags):
        issuer = self.make(ExplodingSCIssuer, ["spider:a"])
        records = [
            {"items": [{"url": "u1"}, {"url": "u2"}]},
            {"items": [{"url": "u3"}]},
        ]
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records)):
            issuer.process_input(InputSource("999/1/1"), sc_args())
        self.assertEqual(sorted(i["url"] for i in issued_items(issuer)), ["u1", "u2", "u3"])

    def test_send_file_triggered_by_default_filesize(self, _tags):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])
        issuer.default_filesize = 2   # flush a slot when it reaches 2 items
        records = [{"url": f"u{i}"} for i in range(5)]
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records)):
            issuer.process_input(InputSource("999/1/1"), sc_args())
        # 5 items, filesize 2 -> two files of 2 written mid-read, 1 left queued (not flushed yet)
        wrote = sum(len(items) for _, items in issuer.written)
        self.assertEqual(wrote, 4)
        self.assertEqual(len(issued_items(issuer)), 1)

    def test_flush_on_each_input(self, _tags):
        # NB: the two issuers share the per-test livedup.bloom (same cwd), so use distinct urls to avoid the
        # first issuer's items being seen as dupes by the second.
        default_issuer = self.make(RecordingSCIssuer, ["spider:a"])
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob([{"url": "u1"}, {"url": "u2"}])):
            default_issuer.process_input(InputSource("999/1/1"), sc_args())
        # default flush_on_each_input=False -> nothing written yet (still queued)
        self.assertEqual(default_issuer.written, [])
        self.assertEqual(len(issued_items(default_issuer)), 2)

        perjob_issuer = self.make(PerJobFlushSCIssuer, ["spider:a"])
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob([{"url": "u3"}, {"url": "u4"}])):
            perjob_issuer.process_input(InputSource("999/1/1"), sc_args())
        # flush_on_each_input=True -> written at end of the job
        self.assertEqual(sum(len(items) for _, items in perjob_issuer.written), 2)

    def test_post_process_runs_after_read_and_before_flush(self, _tags):
        issuer = self.make(PerJobFlushSCIssuer, ["spider:a"])
        records = [{"url": "u1"}, {"url": "u2"}]
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records)):
            issuer.process_input(InputSource("999/1/1"), sc_args())
        kinds = [e[0] for e in issuer.events]
        self.assertEqual(kinds, ["process", "process", "post", "write"])

    def test_remove_inputs_tags_consumed(self, mocked_add_job_tags):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])
        issuer.remove_inputs([InputSource("999/1/7")])
        # tags the consumed job with the CONSUMED tag (there may be other add_job_tags calls at startup).
        mocked_add_job_tags.assert_any_call("999/1/7", [issuer.CONSUMED_TAG])


# --------------------------------------------------------------------------- #
# get_new_inputs spider rotation (cross-loop fairness)                         #
# --------------------------------------------------------------------------- #


@patch("shub_workflow.script.BaseScript.get_jobs")
class GetNewInputsRotationTest(IssuerTestBase):
    def _five_spiders(self):
        global FAKE_SPIDERS
        FAKE_SPIDERS = {name: make_spider("FakeBaseSpider") for name in ["a", "b", "c", "d", "e"]}

    def test_rotates_starting_spider_across_loops(self, mocked_get_jobs):
        self._five_spiders()
        # each spider has a big backlog
        mocked_get_jobs.side_effect = lambda **kw: [{"key": f"{kw['spider']}/1/{i}"} for i in range(10)]
        issuer = self.make(RotatingSCIssuer, ["class:FakeBaseSpider"])

        firsts = []
        for _loop in range(6):
            first = None
            processed = 0
            for _jkey, args in issuer.get_new_inputs():
                if first is None:
                    first = args[1]
                processed += 1
                if processed == 3:   # simulate _issuer_workflow_loop breaking at max_inputs_per_loop
                    break
            firsts.append(first)
        self.assertEqual(firsts, ["a", "b", "c", "d", "e", "a"])

    def test_full_pass_visits_every_spider_once(self, mocked_get_jobs):
        self._five_spiders()
        mocked_get_jobs.side_effect = lambda **kw: [{"key": f"{kw['spider']}/1/0"}]
        issuer = self.make(RotatingSCIssuer, ["class:FakeBaseSpider"])
        spiders = [args[1] for _jkey, args in issuer.get_new_inputs()]
        self.assertEqual(sorted(spiders), ["a", "b", "c", "d", "e"])

    def test_target_class_matches_all_and_spider_matches_one(self, mocked_get_jobs):
        self._five_spiders()
        mocked_get_jobs.side_effect = lambda **kw: [{"key": f"{kw['spider']}/1/0"}]
        issuer = self.make(RotatingSCIssuer, ["spider:c"])
        spiders = [args[1] for _jkey, args in issuer.get_new_inputs()]
        self.assertEqual(spiders, ["c"])


# --------------------------------------------------------------------------- #
# scope_input_to_flow_id                                                       #
# --------------------------------------------------------------------------- #


class ScopedIssuer(RotatingSCIssuer):
    scope_input_to_flow_id = True


@patch("shub_workflow.script.BaseScript.get_jobs")
class ScopeInputToFlowIdTest(IssuerTestBase):
    def test_scopes_get_jobs_to_the_flow_id_tag(self, mocked_get_jobs):
        mocked_get_jobs.side_effect = lambda **kw: [{"key": "a/1/0"}]
        issuer = self.make(ScopedIssuer, ["spider:a", "--flow-id=f1"])
        list(issuer.get_new_inputs())
        _args, kwargs = mocked_get_jobs.call_args
        self.assertEqual(kwargs.get("has_tag"), ["FLOW_ID=f1"])

    def test_no_flow_id_tag_when_flag_unset(self, mocked_get_jobs):
        mocked_get_jobs.side_effect = lambda **kw: [{"key": "a/1/0"}]
        issuer = self.make(RotatingSCIssuer, ["spider:a", "--flow-id=f1"])   # flag defaults False
        list(issuer.get_new_inputs())
        _args, kwargs = mocked_get_jobs.call_args
        self.assertNotIn("has_tag", kwargs)

    def test_no_scope_without_flow_id(self, mocked_get_jobs):
        mocked_get_jobs.side_effect = lambda **kw: [{"key": "a/1/0"}]
        issuer = self.make(ScopedIssuer, ["spider:a"])   # flag set but no flow_id -> reads everything
        list(issuer.get_new_inputs())
        _args, kwargs = mocked_get_jobs.call_args
        self.assertNotIn("has_tag", kwargs)


# --------------------------------------------------------------------------- #
# separate_output_by_source                                                    #
# --------------------------------------------------------------------------- #


class NoSeparateIssuer(RecordingSCIssuer):
    set_item_source = False            # items already carry distinct sources
    separate_output_by_source = False


class SeparateIssuer(RecordingSCIssuer):
    set_item_source = False            # keep the per-record source (default separation)


@patch("shub_workflow.script.BaseScript.add_job_tags")
class SeparateOutputBySourceTest(IssuerTestBase):
    RECORDS = [{"url": "u1", "source": "s1"}, {"url": "u2", "source": "s2"}]

    def test_collapses_all_sources_into_one_slot_bucket(self, _tags):
        issuer = self.make(NoSeparateIssuer, ["spider:a"])
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(self.RECORDS)):
            issuer.process_input(InputSource("999/1/1"), sc_args())
        buckets = issuer.items_queue[None]           # parallel_outputs=1 -> slot None
        self.assertEqual(list(buckets.keys()), [""])  # single collapsed (empty) source bucket
        self.assertEqual(sorted(i["url"] for i in buckets[""].values()), ["u1", "u2"])

    def test_default_keeps_one_bucket_per_source(self, _tags):
        issuer = self.make(SeparateIssuer, ["spider:a"])
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(self.RECORDS)):
            issuer.process_input(InputSource("999/1/1"), sc_args())
        self.assertEqual(sorted(issuer.items_queue[None].keys()), ["s1", "s2"])

    def test_default_filename_drops_source_when_collapsed(self, _tags):
        issuer = self.make(NoSeparateIssuer, ["spider:a"])
        collapsed = os.path.basename(issuer.compute_destination_filename(None, Source(SpiderName(""))))
        sourced = os.path.basename(issuer.compute_destination_filename(None, Source(SpiderName("s1"))))
        self.assertTrue(sourced.startswith("s1_"))
        self.assertFalse(collapsed.startswith("s1_"))


class CustomCrawlManagersIssuer(RecordingSCIssuer):
    source_crawlmanagers = ("py:mymanager.py", "py:othermanager.py")


@patch("shub_workflow.script.BaseScript.add_job_tags")
class StoppedSpiderCrawlManagersTest(IssuerTestBase):
    def _loop_running_check(self, cls):
        issuer = self.make(cls, ["spider:a"])
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob([{"url": "u1"}])):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="a"))
        with patch("shub_workflow.script.BaseScript.get_jobs", return_value=[]), patch(
            "shub_workflow.script.BaseScript.get_project_running_spiders", return_value={SpiderName("a")}
        ) as mocked_running:
            issuer.workflow_loop()
        return mocked_running

    def test_default_crawlmanager_script(self, _tags):
        mocked_running = self._loop_running_check(RecordingSCIssuer)
        mocked_running.assert_called_with(canonical=True, crawlmanagers=("py:crawlmanager.py",))

    def test_custom_crawlmanager_scripts(self, _tags):
        mocked_running = self._loop_running_check(CustomCrawlManagersIssuer)
        mocked_running.assert_called_with(canonical=True, crawlmanagers=("py:mymanager.py", "py:othermanager.py"))


# --------------------------------------------------------------------------- #
# persist_items_queue_on_disk                                                  #
# --------------------------------------------------------------------------- #


class DiskQueueIssuer(RecordingSCIssuer):
    persist_items_queue_on_disk = True
    flush_on_each_input = True


class DiskQueueChunkedIssuer(DiskQueueIssuer):
    items_queue_read_chunk_size = 2


class DiskQueueNoFlushIssuer(RecordingSCIssuer):
    """On-disk queue that keeps its items queued (no per-input flush, batch far from default_filesize)."""

    persist_items_queue_on_disk = True
    default_filesize = 1000


@patch("shub_workflow.script.BaseScript.add_job_tags")
class PersistItemsQueueOnDiskTest(IssuerTestBase):
    def test_bucket_is_sqlitedict_and_items_flush_streamed(self, _tags):
        from sqlitedict import SqliteDict

        issuer = self.make(DiskQueueIssuer, ["spider:a"])
        records = [{"url": "u1"}, {"url": "u2"}, {"url": "u1"}]   # u1 repeated -> deduped
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records)):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="a"))
        buckets = issuer.items_queue[None]
        self.assertEqual(list(buckets.keys()), ["a"])
        self.assertIsInstance(buckets["a"], SqliteDict)     # on-disk bucket, not a plain dict
        # the two unique items were streamed out (u1 deduped), and the bucket was cleared after flushing
        self.assertEqual(sum(len(items) for _, items in issuer.written), 2)
        self.assertEqual(len(buckets["a"]), 0)

    def test_default_bucket_is_plain_dict(self, _tags):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob([{"url": "u1"}])):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="a"))
        self.assertIsInstance(issuer.items_queue[None]["a"], dict)

    def test_bucket_file_lives_in_cwd_not_system_tempdir(self, _tags):
        # the sqlite file goes to cwd (alongside the job's other temporary files) rather than
        # tempfile.gettempdir(), so a big batch does not depend on how much room /tmp happens to have.
        issuer = self.make(DiskQueueIssuer, ["spider:a"])
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob([{"url": "u1"}])):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="a"))
        bucket = issuer.items_queue[None]["a"]
        self.assertEqual(os.path.dirname(bucket.filename), os.getcwd())
        self.assertNotEqual(os.path.dirname(bucket.filename), tempfile.gettempdir())

    def test_disk_bucket_is_read_in_bounded_chunks(self, _tags):
        # regression: sqlitedict's values()/items()/keys() are NOT lazy -- each hands one whole-table SELECT to
        # its writer thread, which pushes every row into an unbounded in-memory Queue ("the entire result will
        # be in memory", per its own docstring). That held a whole batch in RAM and OOM-killed big deliveries
        # even though the items were on disk. The flush must page through the bucket instead, keeping at most
        # items_queue_read_chunk_size items resident.
        from sqlitedict import SqliteDict, SqliteMultithread

        issuer = self.make(DiskQueueChunkedIssuer, ["spider:a"])
        records = [{"url": f"u{i}"} for i in range(5)]
        selects: List = []
        real_select = SqliteMultithread.select

        def spy_select(self, req, arg=None):
            selects.append((req, arg))
            return real_select(self, req, arg)

        def no_whole_table_iteration(*args, **kwargs):
            raise AssertionError("sqlitedict whole-table iteration must not be used: it buffers it all in RAM")

        with patch.object(SqliteMultithread, "select", spy_select), patch.object(
            SqliteDict, "itervalues", no_whole_table_iteration
        ), patch.object(SqliteDict, "iteritems", no_whole_table_iteration), patch.object(
            SqliteDict, "iterkeys", no_whole_table_iteration
        ), patch(
            "shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records)
        ):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="a"))

        # every item was written, in insertion (rowid) order, across the paged reads
        self.assertEqual([i["url"] for _dest, items in issuer.written for i in items], [f"u{i}" for i in range(5)])
        # each paged read asked for at most items_queue_read_chunk_size rows: 5 items / 2 = 3 non-empty chunks
        # plus the final empty one that ends the loop.
        chunked = [(req, arg) for req, arg in selects if "LIMIT" in req]
        self.assertEqual(len(chunked), 4)
        self.assertTrue(all(arg[1] == DiskQueueChunkedIssuer.items_queue_read_chunk_size for _req, arg in chunked))

    def test_pending_count_of_disk_bucket_does_not_raise(self, _tags):
        # regression: the no-new-inputs branch counted pending items with len(bucket.keys()), but on an on-disk
        # bucket keys() is a generator -> TypeError (and counting that way would read the whole table). Only
        # reachable for an issuer that actually loops (loop_mode), which is why it stayed latent.
        issuer = self.make(DiskQueueNoFlushIssuer, ["spider:a"])
        with patch(
            "shub_workflow.script.BaseScript.get_job", return_value=FakeJob([{"url": "u1"}, {"url": "u2"}])
        ):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="a"))
        self.assertEqual(len(issuer.items_queue[None]["a"]), 2)   # queued on disk, not flushed yet

        with patch("shub_workflow.script.BaseScript.get_jobs", return_value=[]), patch(
            "shub_workflow.script.BaseScript.get_project_running_spiders", return_value={SpiderName("a")}
        ):
            issuer.workflow_loop()

        self.assertEqual(issuer.written, [])                      # source still running -> nothing flushed
        self.assertEqual(len(issuer.items_queue[None]["a"]), 2)   # and the bucket is untouched

    def test_persist_items_queue_dir_override(self, _tags):
        subdir = os.path.join(self._tmp, "queuedir")
        os.makedirs(subdir)

        class DirIssuer(DiskQueueIssuer):
            persist_items_queue_dir = subdir

        issuer = self.make(DirIssuer, ["spider:a"])
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob([{"url": "u1"}])):
            issuer.process_input(InputSource("999/1/1"), sc_args(canonical="a"))
        self.assertEqual(os.path.dirname(issuer.items_queue[None]["a"].filename), subdir)


# --------------------------------------------------------------------------- #
# Per-input consumption when flushing per input                                #
# --------------------------------------------------------------------------- #


@patch("shub_workflow.script.BaseScript.add_job_tags")
class RemovePendingAfterEachInputTest(IssuerTestBase):
    def _run_loop(self, issuer, jobs):
        inputs = [(InputSource(k), sc_args(key=k)) for k in jobs]
        with patch.object(issuer, "get_new_inputs", return_value=inputs), patch(
            "shub_workflow.script.BaseScript.get_job",
            side_effect=lambda jk: FakeJob(jobs[str(jk)], key=str(jk)),
        ):
            issuer._issuer_workflow_loop()

    @staticmethod
    def _consumed(mocked_add_job_tags, issuer):
        return sorted(
            c.args[0]
            for c in mocked_add_job_tags.call_args_list
            if len(c.args) >= 2 and c.args[1] == [issuer.CONSUMED_TAG]
        )

    def test_flush_on_each_input_consumes_each_job_exactly_once(self, mocked_add_job_tags):
        issuer = self.make(PerJobFlushSCIssuer, ["spider:a"])
        jobs = {"999/1/1": [{"url": "u1"}], "999/1/2": [{"url": "u2"}]}
        self._run_loop(issuer, jobs)
        # each job flushed then consumed once, right after its process_input — not doubled by the loop's
        # no-items check (which would tag CONSUMED twice), and nothing left pending.
        self.assertEqual(self._consumed(mocked_add_job_tags, issuer), ["999/1/1", "999/1/2"])
        self.assertEqual(dict(issuer.pending_inputs_to_remove), {})

    def test_no_per_input_consumption_without_flush(self, mocked_add_job_tags):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])   # flush_on_each_input=False
        jobs = {"999/1/1": [{"url": "u1"}], "999/1/2": [{"url": "u2"}]}
        self._run_loop(issuer, jobs)
        # items stay queued (default_filesize not reached), so the jobs are not consumed per input; they
        # remain pending for the end-of-loop sweep (unchanged behavior for non-flush issuers).
        self.assertEqual(self._consumed(mocked_add_job_tags, issuer), [])
        self.assertEqual(sorted(issuer.pending_inputs_to_remove), ["999/1/1", "999/1/2"])


# --------------------------------------------------------------------------- #
# _remove_pending uploads stats when it consumes inputs                        #
# --------------------------------------------------------------------------- #


@patch("shub_workflow.script.BaseScript.add_job_tags")
class RemovePendingUploadsStatsTest(IssuerTestBase):
    def test_uploads_stats_when_inputs_are_consumed(self, _tags):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])
        issuer.pending_inputs_to_remove[InputSource("999/1/1")] = set()   # fully flushed -> ready to consume
        with patch.object(issuer, "upload_stats") as mocked_upload, patch.object(issuer, "remove_inputs") as rm:
            issuer._remove_pending()
        rm.assert_called_once_with([InputSource("999/1/1")])
        mocked_upload.assert_called_once()   # stats persisted together with the consumption
        self.assertNotIn(InputSource("999/1/1"), issuer.pending_inputs_to_remove)

    def test_does_not_upload_stats_when_nothing_is_consumed(self, _tags):
        issuer = self.make(RecordingSCIssuer, ["spider:a"])
        # still has un-flushed items -> not ready to consume
        issuer.pending_inputs_to_remove[InputSource("999/1/1")] = {(None, Source(SpiderName("a")))}
        with patch.object(issuer, "upload_stats") as mocked_upload:
            issuer._remove_pending()
        mocked_upload.assert_not_called()
        self.assertIn(InputSource("999/1/1"), issuer.pending_inputs_to_remove)


# --------------------------------------------------------------------------- #
# Accumulate-then-merge (delivery pattern)                                     #
# --------------------------------------------------------------------------- #


@patch("shub_workflow.script.BaseScript.add_job_tags")
class AccumulateMergeTest(IssuerTestBase):
    def test_one_merged_record_per_job(self, _tags):
        issuer = self.make(MergeSCIssuer, ["spider:a"])
        records = [{"url": "u1"}, {"url": "u2"}, {"url": "u3"}]
        with patch("shub_workflow.script.BaseScript.get_job", return_value=FakeJob(records, key="999/1/5")):
            issuer.process_input(InputSource("999/1/5"), sc_args(key="999/1/5"))
        # flush_on_each_input=True -> the single merged record is written for this job
        self.assertEqual(len(issuer.written), 1)
        _destfile, items = issuer.written[0]
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["count"], 3)
        self.assertEqual(items[0]["input_source"], "999/1/5")


# --------------------------------------------------------------------------- #
# IssuerScriptWithFileSystemInput                                              #
# --------------------------------------------------------------------------- #


class FileSystemInputTest(IssuerTestBase):
    def test_reads_batch_file_and_issues(self):
        issuer = self.make(RecordingFSIssuer, [])
        issuer.fshelper.files = {"in/0_x.jl.gz": [{"url": "u1", "source": "s"}, {"url": "u2", "source": "s"}]}
        issuer.process_input(InputSource("in/0_x.jl.gz"), ())
        self.assertEqual(sorted(i["url"] for i in issued_items(issuer)), ["u1", "u2"])

    def test_get_new_inputs_lists_input_folder(self):
        issuer = self.make(RecordingFSIssuer, [])
        issuer.fshelper.files = {"in/0_a.jl.gz": [], "in/0_b.jl.gz": [], "other/x.jl.gz": []}
        inputs = [fname for fname, _args in issuer.get_new_inputs()]
        self.assertEqual(sorted(inputs), ["in/0_a.jl.gz", "in/0_b.jl.gz"])

    def test_explode_on_file_input(self):
        issuer = self.make(ExplodingFSIssuer, [])
        issuer.fshelper.files = {
            "in/0_x.jl.gz": [{"items": [{"url": "u1", "source": "s"}, {"url": "u2", "source": "s"}]}]
        }
        issuer.process_input(InputSource("in/0_x.jl.gz"), ())
        self.assertEqual(sorted(i["url"] for i in issued_items(issuer)), ["u1", "u2"])

    def test_remove_inputs_deletes_when_no_processed_folder(self):
        issuer = self.make(RecordingFSIssuer, [])
        issuer.remove_inputs([InputSource("in/0_x.jl.gz")])
        self.assertEqual(issuer.fshelper.removed, ["in/0_x.jl.gz"])


# --------------------------------------------------------------------------- #
# load_last_outputs                                                           #
# --------------------------------------------------------------------------- #


class ReloadingFSIssuer(RecordingFSIssuer):
    LOAD_DELIVERED_IDS_DAYS = 30
    load_last_outputs_threads = 2


def batch_name(folder: str, days_ago: int, n: int = 0) -> str:
    tstamp = (datetime.utcnow() - timedelta(days=days_ago)).strftime("%Y%m%dT%H%M%S")
    return f"{folder}/s_{tstamp}.{n}.jl.gz"


class LoadLastOutputsTest(IssuerTestBase):
    def test_loads_ids_of_every_folder_within_the_window(self):
        issuer = self.make(ReloadingFSIssuer, [])
        issuer.fshelper.files = {
            batch_name("out", 1): [{"id": "a", "source": "s"}, {"id": "b", "source": "s"}],
            batch_name("down", 2): [{"original_id": "c", "id": "x"}, {"id": "d"}, {"other": "e"}],
            batch_name("down", 40): [{"id": "old"}],
        }
        issuer.load_last_outputs(("out", "down"), id_field=("original_id", "id"))
        for id_ in ("a", "b", "c", "d"):
            self.assertIn(id_, issuer.seen)
        for id_ in ("x", "e", "old"):
            self.assertNotIn(id_, issuer.seen)
        self.assertEqual(issuer.stats.get_value("urls/seen"), 4)
        self.assertEqual(issuer.stats.get_value("urls/seen/s"), 2)

    def test_more_files_than_threads_all_loaded_and_cleaned(self):
        issuer = self.make(ReloadingFSIssuer, [])
        issuer.fshelper.files = {batch_name("out", 1, n): [{"id": f"id{n}"}] for n in range(25)}
        issuer.load_last_outputs(("out",))
        self.assertEqual(issuer.stats.get_value("urls/seen"), 25)
        self.assertTrue(all(f"id{n}" in issuer.seen for n in range(25)))
        # only the bloom file is left in the cwd: the downloaded files went to a temporary folder, now removed
        self.assertEqual(os.listdir("."), ["livedup.bloom"])

    def test_vanished_file_is_skipped(self):
        issuer = self.make(ReloadingFSIssuer, [])
        present = batch_name("out", 1, 1)
        issuer.fshelper.files = {present: [{"id": "a"}]}
        # listed, but removed before its download: the fake fshelper raises on it
        issuer.fshelper.list_path = lambda prefix: [batch_name("out", 1, 0), present]
        issuer.load_last_outputs(("out",))
        self.assertIn("a", issuer.seen)
        self.assertEqual(issuer.stats.get_value("urls/seen"), 1)


# --------------------------------------------------------------------------- #
# ids cache                                                                   #
# --------------------------------------------------------------------------- #


class CacheFakeFSHelper(FakeFSHelper):
    """Adds raw files (the ids cache files: gzipped header + ids), uploaded by mv_file() from a local file, and
    records downloads."""

    def __init__(self):
        super().__init__()
        self.raw: dict = {}   # fname -> gzipped bytes
        self.downloaded: List[str] = []

    def list_path(self, prefix):
        return sorted(f for f in list(self.files) + list(self.raw) if f.startswith(prefix))

    def download_file(self, src, dst=None):
        self.downloaded.append(src)
        if src in self.raw:
            with open(dst, "wb") as w:
                w.write(self.raw[src])
        else:
            super().download_file(src, dst)

    def mv_file(self, src, dst):
        super().mv_file(src, dst)
        with open(src, "rb") as r:
            self.raw[dst] = r.read()
        os.remove(src)

    def rm_file(self, path):
        super().rm_file(path)
        self.raw.pop(path, None)

    def cache_files(self):
        return sorted(f for f in self.raw if f.endswith(".ids.gz"))

    def read_cache(self, fname):
        lines = gzip.decompress(self.raw[fname]).decode().splitlines()
        return json.loads(lines[0]), lines[1:]


def cache_name(days_ago: int, n: int = 0) -> str:
    tstamp = (datetime.utcnow() - timedelta(days=days_ago)).strftime("%Y%m%dT%H%M%S")
    return f"cache/ids_{tstamp}_{n}.ids.gz"


def cache_bytes(ids, covers, sources=None):
    header = {"count": len(ids), "sources": sources or {}, "covers": covers}
    return gzip.compress("".join(f"{line}\n" for line in [json.dumps(header)] + list(ids)).encode())


class CachingFSIssuer(ReloadingFSIssuer):
    ids_cache_folder = "cache"
    ids_cache_merge_size = 3

    def init_fshelper(self):
        return CacheFakeFSHelper()


class IdsCacheTest(IssuerTestBase):
    def make_issuer(self) -> CachingFSIssuer:
        return self.make(CachingFSIssuer, [])

    def test_output_files_are_not_cached_when_written(self):
        issuer = self.make_issuer()
        issuer.process_item(cast(MyItem, {"url": "u1", "source": "s"}), InputSource("in/s_x.jl.gz"))
        issuer.flush_files()
        self.assertEqual(len(issuer.written), 1)
        self.assertEqual(issuer.fshelper.raw, {})

    def test_first_reload_caches_the_output_files_in_files_of_about_merge_size_ids(self):
        issuer = self.make_issuer()
        fs = issuer.fshelper
        fs.files = {batch_name("out", n + 1, n): [{"id": f"id{n}", "source": "s"}] for n in range(5)}
        issuer.load_last_outputs(("out",))
        self.assertEqual(issuer.stats.get_value("urls/seen"), 5)
        headers = [fs.read_cache(f)[0] for f in fs.cache_files()]
        self.assertEqual(sorted(h["count"] for h in headers), [2, 3])
        self.assertEqual(sorted(c for h in headers for c in h["covers"]), sorted(os.path.basename(f) for f in fs.files))
        self.assertEqual(sum(h["sources"]["s"] for h in headers), 5)
        self.assertEqual(fs.removed, [])   # output files are never removed
        # each cache file is named by the newest output file it covers
        for fname in fs.cache_files():
            header = fs.read_cache(fname)[0]
            newest = max(c.split("_")[1].split(".")[0] for c in header["covers"])
            self.assertIn(f"ids_{newest}_", fname)

    def test_reload_reads_cache_files_and_only_the_uncovered_output_files(self):
        issuer = self.make_issuer()
        covered, uncovered = batch_name("out", 1, 0), batch_name("down", 2, 1)
        covered_base = os.path.basename(covered)
        fs = issuer.fshelper
        # the output content differs from its cache, to tell which one was read
        fs.files = {covered: [{"id": "from_output"}], uncovered: [{"id": "c", "source": "s"}]}
        old_cache = cache_name(1)
        fs.raw = {old_cache: cache_bytes(["a", "b"], [covered_base], {"s": 2})}
        issuer.load_last_outputs(("out", "down"))
        for id_ in ("a", "b", "c"):
            self.assertIn(id_, issuer.seen)
        self.assertNotIn("from_output", issuer.seen)
        self.assertNotIn(covered, fs.downloaded)
        self.assertEqual(issuer.stats.get_value("urls/seen"), 3)
        self.assertEqual(issuer.stats.get_value("urls/seen/s"), 3)
        # the cache file below merge size and the uncovered output are merged; the old cache file is removed
        (merged,) = fs.cache_files()
        header, ids = fs.read_cache(merged)
        self.assertEqual(sorted(ids), ["a", "b", "c"])
        self.assertEqual(sorted(header["covers"]), sorted([covered_base, os.path.basename(uncovered)]))
        self.assertEqual(fs.removed, [old_cache])

    def test_an_id_read_again_downstream_under_another_file_name_is_cached_once(self):
        issuer = self.make_issuer()
        fs = issuer.fshelper
        cached = os.path.basename(batch_name("out", 3))
        fs.raw = {cache_name(3): cache_bytes(["a"], [cached], {"s": 1})}
        # "b" was in an output batch, and again in the downstream file produced from it, under another name
        fs.files = {
            batch_name("out", 2, 0): [{"id": "b", "source": "s"}],
            batch_name("down", 1, 1): [{"original_id": "a", "source": "s"}, {"original_id": "b", "source": "s"}],
        }
        issuer.load_last_outputs(("out", "down"), id_field=("original_id", "id"))
        (merged,) = fs.cache_files()
        header, ids = fs.read_cache(merged)
        self.assertEqual(sorted(ids), ["a", "b"])
        self.assertEqual(header["count"], 2)
        self.assertEqual(header["sources"], {"s": 2})
        self.assertEqual(issuer.stats.get_value("urls/seen"), 2)
        self.assertEqual(issuer.stats.get_value("urls/reload_repeated"), 2)

    def test_second_reload_reads_only_the_cache_files(self):
        issuer = self.make_issuer()
        fs = issuer.fshelper
        fs.files = {batch_name("out", 1, n): [{"id": f"id{n}"}] for n in range(3)}
        issuer.load_last_outputs(("out",))
        fs.downloaded.clear()
        again = self.make_issuer()
        again.fshelper = fs
        again.load_last_outputs(("out",))
        self.assertEqual(fs.downloaded, fs.cache_files())
        self.assertEqual(len(fs.downloaded), 1)
        self.assertEqual(again.stats.get_value("urls/seen"), 3)

    def test_progress_is_logged_after_each_file_until_the_last_one_is_loaded(self):
        issuer = self.make_issuer()
        issuer.load_last_outputs_log_interval = 0
        fs = issuer.fshelper
        # more cache files than the download window (2 * load_last_outputs_threads): the last ones are loaded once
        # every download is done, so no download log line marks their progress
        fs.raw = {cache_name(1, n): cache_bytes([f"c{n}_{i}" for i in range(3)], [f"x{n}"]) for n in range(6)}
        fs.files = {batch_name("out", 1): [{"id": "o"}]}
        with self.assertLogs("shub_workflow.issuer", "INFO") as logs:
            issuer.load_last_outputs(("out",))
        progress = [line for line in logs.output if "so far" in line]
        self.assertEqual(len(progress), 7)
        self.assertIn("Loaded 19 ids of 7 files so far", progress[-1])

    def test_progress_log_is_throttled(self):
        issuer = self.make_issuer()
        issuer.load_last_outputs_log_interval = 3600
        fs = issuer.fshelper
        fs.raw = {cache_name(1, n): cache_bytes([f"c{n}_{i}" for i in range(3)], [f"x{n}"]) for n in range(6)}
        with self.assertLogs("shub_workflow.issuer", "INFO") as logs:
            issuer.load_last_outputs(("out",))
        self.assertEqual([line for line in logs.output if "so far" in line], [])

    def test_full_cache_file_and_a_lone_small_one_are_kept(self):
        issuer = self.make_issuer()
        fs = issuer.fshelper
        full, lone = cache_name(1, 0), cache_name(1, 1)
        fs.raw = {full: cache_bytes(["a", "b", "c"], ["x"]), lone: cache_bytes(["d"], ["y"])}
        issuer.load_last_outputs(("out",))
        self.assertEqual(fs.cache_files(), sorted([full, lone]))
        self.assertEqual(fs.removed, [])
        self.assertEqual(issuer.stats.get_value("urls/seen"), 4)

    def test_cache_files_out_of_the_window_are_ignored(self):
        issuer = self.make_issuer()
        fs = issuer.fshelper
        fs.raw = {cache_name(40): cache_bytes(["old"], ["x"])}
        issuer.load_last_outputs(("out",))
        self.assertNotIn("old", issuer.seen)
        self.assertEqual(fs.downloaded, [])


class StoppedSpiderFlushTest(IssuerTestBase):
    def test_running_spiders_read_once_per_loop(self):
        issuer = self.make(RecordingFSIssuer, [])
        for source in ("s1", "s2", "s3"):
            issuer.process_item(cast(MyItem, {"url": f"u-{source}", "source": source}), InputSource("in/0_x.jl.gz"))
        # both stopped sources were already seen stopped in an earlier loop, long enough ago to flush them now
        issuer.running_spiders_check_time.update({"s1": 0, "s3": 0})
        with patch(
            "shub_workflow.script.BaseScript.get_project_running_spiders", return_value={SpiderName("s2")}
        ) as mocked, patch.object(issuer, "get_new_inputs", return_value=[]):
            issuer.workflow_loop()
        self.assertEqual(mocked.call_count, 1)
        # the stopped sources were flushed, the running one is still pending
        self.assertEqual(sorted(items[0]["url"] for _dest, items in issuer.written), ["u-s1", "u-s3"])
        self.assertEqual([i["url"] for i in issued_items(issuer)], ["u-s2"])


class DupesReportTest(IssuerTestBase):
    def feed(self, issuer, urls_by_source):
        for source, urls in urls_by_source.items():
            for url in urls:
                issuer.process_item(cast(MyItem, {"url": url, "source": source}), InputSource("in/0_x.jl.gz"))

    def report_lines(self, logs):
        return [line.split("UTC, ", 1)[1] for line in logs.output if "Dupes report" in line]

    def test_report_per_source_and_total_then_reset(self):
        issuer = self.make(RecordingFSIssuer, [])
        self.feed(issuer, {"s2": ["a", "b", "a", "a"], "s1": ["c"]})
        with self.assertLogs("shub_workflow.issuer", "INFO") as logs:
            issuer.log_dupes_report()
        self.assertEqual(
            self.report_lines(logs),
            [
                "source 's1': read 1, dupes 0 (0.00%), issued 1",
                "source 's2': read 4, dupes 2 (50.00%), issued 2",
                "source 'TOTAL': read 5, dupes 2 (40.00%), issued 3",
            ],
        )
        # the next report covers only what was read since: "a" is still a dupe, the cumulative stat is untouched
        self.feed(issuer, {"s2": ["a"]})
        with self.assertLogs("shub_workflow.issuer", "INFO") as logs:
            issuer.log_dupes_report()
        self.assertEqual(
            self.report_lines(logs),
            [
                "source 's2': read 1, dupes 1 (100.00%), issued 0",
                "source 'TOTAL': read 1, dupes 1 (100.00%), issued 0",
            ],
        )
        self.assertEqual(issuer.stats.get_value("urls/dupes"), 3)

    def test_loop_reports_only_once_the_period_boundary_is_passed(self):
        issuer = self.make(RecordingFSIssuer, [])
        # periods are aligned to multiples of the period since the epoch: with 1 day, the next UTC midnight
        self.assertEqual(issuer.next_dupes_report % 86400, 0)
        self.assertTrue(0 < issuer.next_dupes_report - issuer.period_start <= 86400)
        self.feed(issuer, {"s1": ["a"]})
        with patch("shub_workflow.script.BaseScript.get_project_running_spiders", return_value={SpiderName("s1")}), \
                patch.object(issuer, "get_new_inputs", return_value=[]), \
                patch.object(issuer, "log_dupes_report") as mocked_report:
            issuer.workflow_loop()
            mocked_report.assert_not_called()
            issuer.next_dupes_report = 0
            issuer.workflow_loop()
            mocked_report.assert_called_once()

    def test_disabled(self):
        class NoReportIssuer(RecordingFSIssuer):
            dupes_report_period_secs = 0

        issuer = self.make(NoReportIssuer, [])
        self.assertEqual(issuer.next_dupes_report, float("inf"))
