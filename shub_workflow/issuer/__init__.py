import os
import re
import abc
import json
import time
import gzip
import shutil
import hashlib
import logging
import tempfile
from uuid import uuid4
from datetime import datetime, timedelta
from itertools import cycle
from collections import defaultdict, Counter, deque
from concurrent.futures import Future, ThreadPoolExecutor
from typing import (
    List,
    Optional,
    Dict,
    Set,
    NewType,
    Tuple,
    Iterable,
    Any,
    Generic,
    TypeVar,
    TypedDict,
    Union,
    Type,
    Mapping,
    MutableMapping,
    Iterator,
    Deque,
    cast,
)

import jmespath
import dateparser
from typing_extensions import NotRequired
from bloom_filter2 import BloomFilter
from sqlitedict import SqliteDict
from scrapy import Spider
from scrapinghub.client.jobs import Job

from shub_workflow.script import BaseLoopScript, SpiderName, JobKey, JobDict
from shub_workflow.utils.dupefilter import DupesFilterProtocol


def hash_mod(text, divisor):
    """
    returns the module of dividing text md5 hash over given divisor
    """
    if isinstance(text, str):
        text = text.encode("utf8")
    md5 = hashlib.md5()
    md5.update(text)
    digest = md5.hexdigest()
    return int(digest, 16) % divisor


LOGGER = logging.getLogger(__name__)


Slot = NewType("Slot", str)

TSTAMP_RE = re.compile(r"_\d{8}T\d{6}")

# name suffix of the ids cache files (see IssuerScript.ids_cache_folder)
IDS_CACHE_SUFFIX = ".ids.gz"


def _write_ids_cache_file(localfile: str, header: Dict[str, Any], ids_path: str):
    """
    An ids cache file is gzipped text: a first line with a json header, then one id per line. The header has the
    number of ids ("count"), how many of them come from each source ("sources"), and the names of the output files
    whose ids the file holds ("covers").
    """
    with gzip.open(localfile, "wt") as w, open(ids_path) as r:
        w.write(json.dumps(header) + "\n")
        shutil.copyfileobj(r, w)


def _newest_tstamp(fnames: Iterable[str]) -> str:
    tstamps = [m.group() for m in map(TSTAMP_RE.search, fnames) if m is not None]
    return max(tstamps) if tstamps else datetime.utcnow().strftime("_%Y%m%dT%H%M%S")


class _ReloadProgress:
    """
    Used by IssuerScript.load_last_outputs() to log its progress, from the main thread, once a file's ids are loaded
    and at most every interval seconds. The download log lines are no sign of progress: the downloads run ahead of
    the loading, so the last ones are logged long before the ids of the files still waiting in the download window
    are loaded. With cache files of millions of ids, that wait lasts hours, and a job silent for that long is
    cancelled as stalled by Scrapy Cloud.
    """

    def __init__(self, interval: float):
        self.interval = interval
        self.files = 0
        self.ids = 0
        self.last_log = time.time()

    def loaded(self, fname: str, ids: int):
        self.files += 1
        self.ids += ids
        now = time.time()
        if now - self.last_log >= self.interval:
            self.last_log = now
            LOGGER.info(f"Loaded {self.ids} ids of {self.files} files so far (last: {os.path.basename(fname)}).")


class _IdsCacheMerger:
    """
    Used by IssuerScript.load_last_outputs(). Gathers the ids of the output files that no cache file covers yet, and
    of the cache files with fewer than merge_size ids, and writes them to the cache folder in files of about
    merge_size ids. The cache files merged into a new one are removed only once it is uploaded, so a shutdown at any
    point loses no id: at worst some ids are left in two cache files, which is harmless.
    """

    def __init__(self, fshelper, cache_folder: str, prefix: str, merge_size: int, tmpdir: str):
        self.fshelper = fshelper
        self.cache_folder = cache_folder
        self.prefix = prefix
        self.merge_size = merge_size
        self.tmpdir = tmpdir
        self.written = 0
        self._new_buffer()

    def _new_buffer(self):
        self.ids_path = os.path.join(self.tmpdir, f"merging_{uuid4().hex}.txt")
        # the ids wait on local disk, not in memory: merge_size ids may be hundreds of MB as python strings
        self.ids_file = open(self.ids_path, "w")
        self.count = 0
        self.covers: List[str] = []
        self.sources: Counter = Counter()
        self.to_remove: List[str] = []
        self.inputs = 0

    def write_id(self, id_: str):
        self.ids_file.write(f"{id_}\n")
        self.count += 1

    def add_input(self, covers: List[str], sources: Mapping[str, int], remove: Optional[str] = None):
        """
        Call it after the ids of an input were written with write_id(). remove is the input's cache file, to remove
        once merged (None for an output file, which is never removed).
        """
        self.covers.extend(covers)
        self.sources.update(sources)
        self.inputs += 1
        if remove is not None:
            self.to_remove.append(remove)
        if self.count >= self.merge_size:
            self.flush()

    def flush(self):
        self.ids_file.close()
        # a lone cache file would be rewritten as it is: keep it instead
        if self.count and not (self.inputs == 1 and self.to_remove):
            header = {"count": self.count, "sources": dict(self.sources), "covers": self.covers}
            name = f"{self.prefix}ids{_newest_tstamp(self.covers)}_{uuid4().hex[:8]}{IDS_CACHE_SUFFIX}"
            localfile = self.ids_path + ".gz"
            _write_ids_cache_file(localfile, header, self.ids_path)
            dest = os.path.join(self.cache_folder, name)
            self.fshelper.mv_file(localfile, dest)
            for fname in self.to_remove:
                self.fshelper.rm_file(fname)
            self.written += 1
            LOGGER.info(f"Merged {self.count} ids of {self.inputs} files into {dest}.")
        os.remove(self.ids_path)
        self._new_buffer()

    def close(self):
        self.flush()
        self.ids_file.close()
        os.remove(self.ids_path)


ItemId = NewType("ItemId", str)
Source = NewType("Source", SpiderName)
InputSource = NewType("InputSource", str)


class IssuerItem(TypedDict):
    # unique id
    id: ItemId
    # source crawler name or canonical name
    source: Source
    # from where we are reading the item (i.e. job key or input file name)
    input_source: InputSource
    # search keywords from where the item cames from
    search_keywords: NotRequired[Set[str]]


ITEMTYPE = TypeVar("ITEMTYPE", bound=IssuerItem)
PROCESS_INPUT_ARGS_TYPE = TypeVar("PROCESS_INPUT_ARGS_TYPE", bound=Tuple[Any, ...])


class MyJsonEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, set):
            return list(obj)
        return super().default(obj)


class IssuerScript(BaseLoopScript, Generic[ITEMTYPE, PROCESS_INPUT_ARGS_TYPE]):
    MAX_ITEMS: int = 200_000_000
    ERRORS_RATE: float = 1e-8
    default_filesize: int = 10_000
    output_folder: str
    parallel_outputs: int = 1
    input_slot: Optional[Slot] = None
    output_slot: Optional[Slot] = None
    dedupe = True
    min_wait_time_secs_to_flush_stopped_spiders: int = 0
    # Scripts (in the format py:<basename>.py) that schedule the spiders this issuer consumes. While one of them is
    # running with a source spider among its arguments, that source is considered still running, so its partial batch
    # is not flushed yet (see min_wait_time_secs_to_flush_stopped_spiders).
    source_crawlmanagers: Tuple[str, ...] = ("py:crawlmanager.py",)
    max_inputs_per_loop = -1
    # how many days back in time is the limit of output and other downstream files to read for filling
    # the deduplication cache. If not set, the deduplication performed will be limited to the cache
    # in memory during the live of the job. True deduplicator application requires this to be set.
    # You must also call load_last_outputs() on __init__() with the proper arguments for your application.
    LOAD_DELIVERED_IDS_DAYS: int
    # how many files load_last_outputs() downloads in parallel. Reloading a long dedupe history means many thousands
    # of small files, whose time is dominated by the latency of each download rather than by its size.
    load_last_outputs_threads: int = 16
    # load_last_outputs() logs its progress at most every this many seconds, once a file's ids are loaded. It must be
    # well below the Scrapy Cloud stall timeout (1 hour without log lines): the time a single file takes to load adds
    # to it.
    load_last_outputs_log_interval: float = 300
    # Folder where load_last_outputs() keeps the ids of the output files it has read, in files of about
    # ids_cache_merge_size ids, so that the next reload reads only those cache files plus the output files written
    # since (or not cached yet for any other reason). The first reload builds the cache of the existing outputs, and
    # the output files themselves are never touched. None (default) disables the cache. Give each issuer instance
    # its own folder, or a distinct load_last_outputs() prefix.
    ids_cache_folder: Optional[str] = None
    ids_cache_merge_size: int = 5_000_000
    # if True, close once there are no more inputs to read
    close_on_no_inputs = False
    # Optional jmespath expression selecting, within each raw input record, the list of objects to explode:
    # when set, process_item() is called once per selected object instead of once per raw record. Lets a
    # spider that emits records bundling several issuable objects be consumed without overriding
    # process_input(). None (default) => each raw record is processed as a single item.
    explode_input_items: Optional[str] = None
    # If True (default), output is grouped by source: one output file per (slot, source), the source
    # prefixed in the default filename. If False, all sources of a slot share a single output queue, so
    # items pack into default_filesize-sized files regardless of source (one file per slot) and the source
    # is dropped from the default filename. When False, the per-source "stopped spider" partial flush does
    # not apply (a slot's batch flushes only at default_filesize or on close).
    separate_output_by_source: bool = True
    # By default each output queue bucket (items_queue[slot][source]) is an in-memory dict — fast, but it holds
    # a whole batch in RAM until flushed. Set to True to back each bucket with an on-disk SqliteDict instead:
    # much lower memory (items live on disk, streamed to the output file at flush), at the cost of speed. Use
    # it when items are large (e.g. a delivery of records carrying heavy metadata) and a batch would not fit
    # in memory. Default False (keep the fast in-memory dict).
    persist_items_queue_on_disk: bool = False
    # Directory for the on-disk SqliteDict files used when persist_items_queue_on_disk is set. Defaults to the
    # current working directory instead of tempfile's default /tmp, so the queue lands on the same filesystem
    # as the job's other temporary files. Point it elsewhere when a batch needs more room than /tmp (or the
    # cwd device) has.
    persist_items_queue_dir: Optional[str] = None
    # How many items to read at a time from an on-disk output queue bucket while writing the output file (see
    # _iter_bucket_values: sqlitedict's own iteration would hold the WHOLE batch in memory). Peak memory at
    # flush time is roughly this many items, so keep it small when items are big: 100 items of 100 KB ~ 10 MB.
    # Only relevant with persist_items_queue_on_disk.
    items_queue_read_chunk_size: int = 100
    # Every this many seconds (default: 1 day), log a report of the items read, the duplicates found and the items
    # issued during that period, per source and in total (see log_dupes_report()). The urls/dupesrate stats are
    # cumulative over the whole job, so in an issuer that runs for days they hide a recent change. The reports are
    # aligned to multiples of the period since the epoch (with the default, UTC days), so the reports of several
    # issuer jobs cover the same windows. The check runs once per loop, so a report closes up to one loop after the
    # boundary. The last report, on close, covers a partial period. 0 disables the reports.
    dupes_report_period_secs: int = 86400

    def __init__(self):
        super().__init__()
        if self.fshelper.exists("livedup.bloom"):
            LOGGER.warning("A livedup.bloom cache already exists. Will use it.")
        self.seen: DupesFilterProtocol = BloomFilter(
            max_elements=self.MAX_ITEMS, error_rate=self.ERRORS_RATE, filename=("livedup.bloom", -1)
        )
        if self.dedupe:
            LOGGER.info(f"Max capacity: {self.MAX_ITEMS}")
        self.items_queue: Dict[Union[Slot, None], Dict[Source, MutableMapping[ItemId, ITEMTYPE]]] = defaultdict(
            lambda: defaultdict(self._new_items_bucket)
        )
        self.pending_inputs_to_remove: Dict[InputSource, Set[Tuple[Union[Slot, None], Source]]] = defaultdict(set)
        self.processed_count = 0
        self.dupescounters: Dict[str, int] = Counter()
        self.totalcounters: Dict[str, int] = Counter()
        self.running_spiders_check_time: Dict[Source, int] = {}
        self.__loaded_delivered: bool = False
        self.period_read: Dict[str, int] = Counter()
        self.period_dupes: Dict[str, int] = Counter()
        self.period_issued: Dict[str, int] = Counter()
        self.period_start: float = time.time()
        self.next_dupes_report: float = self._next_report_boundary(self.period_start)

    @abc.abstractmethod
    def build_item_id(self, item: ITEMTYPE) -> ItemId:
        """
        Create item id from its fields
        """

    @staticmethod
    def adapt_input_item(item: Mapping[str, Any]) -> ITEMTYPE:
        """
        If the input item is not already in the expected format, adapt it to match the expected ITEMTYPE.
        By default, it assumes that input item is already in the correct format and just casts it.
        You can override this method if you need to adapt input items before processing them.
        """
        return cast(ITEMTYPE, item)

    def explode_input_record(self, record: Mapping[str, Any]) -> List[Mapping[str, Any]]:
        """
        Given a raw input record, return the list of raw items to process from it. With explode_input_items
        set (a jmespath expression) it returns the objects the expression selects inside the record (so one
        record yields many items); otherwise it returns the record itself as a single item. adapt_input_item()
        is applied afterwards, per returned item.
        """
        if self.explode_input_items is None:
            return [record]
        return jmespath.search(self.explode_input_items, record) or []

    def process_item(self, item: ITEMTYPE, input_source: InputSource):
        """
        It must be called from process_input() (which you need to implement) for each item retrieved.
        """
        item["input_source"] = input_source
        canonical_name = item["source"]

        self.totalcounters[canonical_name] += 1
        self.period_read[canonical_name] += 1
        item["id"] = self.build_item_id(item)

        if item["id"] in self.seen:
            self.stats.inc_value("urls/dupes")
            self.dupescounters[canonical_name] += 1
            self.period_dupes[canonical_name] += 1

        if not self.dedupe or item["id"] not in self.seen:
            self.issue_item(item)
            self.period_issued[canonical_name] += 1
            self.seen.add(item["id"])
            self.stats.inc_value("urls/issued")
            self.stats.inc_value("urls/seen")
            self.stats.inc_value(f"urls/seen/{canonical_name}")
            self.stats.inc_value(f"urls/issued/{canonical_name}")

        self.processed_count += 1

    def get_output_slot_for_item(self, item: ITEMTYPE, input_field: str = "id") -> Union[Slot, None]:
        input_value = cast(Mapping[str, Any], item)[input_field]
        return (
            Slot(str(hash_mod(input_value, self.parallel_outputs)))
            if self.output_slot is None and self.parallel_outputs > 1
            else self.output_slot
        )

    def get_filesize_from_item(self, item: ITEMTYPE) -> int:
        """
        Typically, the filesize is constant. But in some applications, file size
        is regulated by indicator data in items.
        """
        return self.default_filesize

    def output_source(self, item: ITEMTYPE) -> Source:
        """The source bucket an item is queued and written under. By default the item's own source, so output
        is grouped and named per source. When separate_output_by_source is False it returns an empty source,
        collapsing all sources of a slot into a single queue (items pack into default_filesize files across
        sources, and the source is dropped from the default filename)."""
        if self.separate_output_by_source:
            return item["source"]
        return Source(SpiderName(""))

    def _new_items_bucket(self) -> MutableMapping[ItemId, ITEMTYPE]:
        # a per-(slot, source) output queue bucket: an on-disk SqliteDict when persist_items_queue_on_disk is
        # set (low memory), otherwise a plain in-memory dict (fast; the default).
        if self.persist_items_queue_on_disk:
            # keep the sqlite file in cwd by default rather than tempfile's default /tmp (see
            # persist_items_queue_dir).
            directory = self.persist_items_queue_dir or os.getcwd()
            return SqliteDict(tempfile.mktemp(dir=directory), flag="n", autocommit=True)
        return {}

    def _iter_bucket_values(self, bucket: MutableMapping[ItemId, ITEMTYPE]) -> Iterator[ITEMTYPE]:
        """Iterate over an output queue bucket's items with bounded memory.

        NEVER iterate an on-disk bucket through sqlitedict's own values()/items()/keys(): those are not lazy.
        Each hands one SELECT over the whole table to sqlitedict's writer thread, which pushes every matching
        row into an UNBOUNDED Queue as fast as sqlite yields them, with no back-pressure from the consumer
        (its select() docstring states it outright: "the entire result will be in memory"). Iterating that
        way holds the entire batch in RAM -- precisely what the on-disk queue exists to avoid, and what
        OOM-killed big deliveries even though the items really were on disk.

        So read an on-disk bucket in chunks, keyset-paginated by rowid, holding at most
        items_queue_read_chunk_size items at a time.
        """
        if not isinstance(bucket, SqliteDict):
            # a plain in-memory dict: its values are resident anyway and its iteration is genuinely lazy.
            yield from bucket.values()
            return
        get_chunk = 'SELECT rowid, value FROM "%s" WHERE rowid > ? ORDER BY rowid LIMIT ?' % bucket.tablename
        last_rowid = 0
        while True:
            # list() materializes one chunk (bounded by the LIMIT), not the whole table.
            rows = list(bucket.conn.select(get_chunk, (last_rowid, self.items_queue_read_chunk_size)))
            if not rows:
                return
            for _rowid, value in rows:
                yield cast(ITEMTYPE, bucket.decode(value))
            last_rowid = rows[-1][0]   # keyset pagination: resume after the last row read

    def issue_item(self, item: ITEMTYPE):
        slot = self.get_output_slot_for_item(item)
        self.enqueue_item(item, slot)
        filesize = self.get_filesize_from_item(item)
        source = self.output_source(item)
        if len(self.items_queue[slot][source]) >= filesize:
            self.send_file(slot, source)

    def enqueue_item(self, item: ITEMTYPE, slot: Union[Slot, None]):
        input_source: InputSource = item["input_source"]
        self.add_item_to_queue(item, slot)
        self.pending_inputs_to_remove[input_source].add((slot, self.output_source(item)))

    def add_item_to_queue(self, item: ITEMTYPE, slot: Union[Slot, None]):
        bucket = self.items_queue[slot][self.output_source(item)]
        if item["id"] not in bucket or "search_keywords" not in item:
            bucket[item["id"]] = item
        else:
            merged = bucket[item["id"]]
            merged["search_keywords"].update(item["search_keywords"])
            bucket[item["id"]] = merged  # write back so an on-disk (SqliteDict) bucket persists the merge

    def write_items_file(self, items: Iterable[ITEMTYPE], destfile: str) -> int:
        count = 0
        with gzip.open("itemsout.jl.gz", "wt") as fz:
            for im in items:
                fz.write(json.dumps(im, cls=MyJsonEncoder) + "\n")
                count += 1
        self.fshelper.mv_file("itemsout.jl.gz", destfile)
        LOGGER.info(f"Wrote {count} records to {destfile}")
        return count

    def compute_destination_filename(self, output_slot: Union[Slot, None], source: Source) -> str:
        destname = datetime.utcnow().strftime("%Y%m%dT%H%M%S.%f")
        if self.input_slot is not None:
            destname = f"{destname}_{self.input_slot}"
        if source:
            destname = f"{source}_{destname}"

        if output_slot is not None:
            destfile = os.path.join(self.output_folder, f"{output_slot}_{destname}.jl.gz")
        else:
            destfile = os.path.join(self.output_folder, f"{destname}.jl.gz")

        return destfile

    def send_file(self, output_slot: Union[Slot, None], source: Source):
        destfile = self.compute_destination_filename(output_slot, source)

        bucket = self.items_queue[output_slot][source]
        # stream the bucket's items into the output file in bounded chunks (never bucket.values(), which would
        # pull the whole batch into memory -- see _iter_bucket_values).
        count = self.write_items_file(self._iter_bucket_values(bucket), destfile)
        self.stats.inc_value("records/wrote", count)
        if source:
            self.stats.inc_value(f"records/{source}/wrote", count)
            if output_slot is not None:
                self.stats.inc_value(f"records/{output_slot}/{source}/wrote", count)
        bucket.clear()  # empties the dict, or the on-disk SqliteDict (its file is reused for the next batch)

        for slots_sources in self.pending_inputs_to_remove.values():
            slots_sources.discard((output_slot, source))

    def _next_report_boundary(self, after: float) -> float:
        period = self.dupes_report_period_secs
        return (after // period + 1) * period if period > 0 else float("inf")

    def log_dupes_report(self):
        """
        Log, per source and in total, the items read, the duplicates found and the items issued since the last
        report, and reset the counters. Each line has the form:

            Dupes report <start> - <end> UTC, source '<source>': read <n>, dupes <n> (<rate>%), issued <n>

        with source 'TOTAL' for the totals line.
        """
        end = time.time()
        fmt = "%Y-%m-%d %H:%M:%S"
        window = f"{time.strftime(fmt, time.gmtime(self.period_start))} - {time.strftime(fmt, time.gmtime(end))} UTC"
        lines = [
            (source, self.period_read[source], self.period_dupes[source], self.period_issued[source])
            for source in sorted(self.period_read)
        ]
        lines.append(
            ("TOTAL", sum(self.period_read.values()), sum(self.period_dupes.values()), sum(self.period_issued.values()))
        )
        for source, read, dupes, issued in lines:
            rate = f"{100 * dupes / read:.2f}" if read else "0.00"
            LOGGER.info(
                f"Dupes report {window}, source '{source}': read {read}, dupes {dupes} ({rate}%), issued {issued}"
            )
        self.period_read.clear()
        self.period_dupes.clear()
        self.period_issued.clear()
        self.period_start = end
        self.next_dupes_report = self._next_report_boundary(end)

    def on_close(self):
        if self.dupes_report_period_secs > 0:
            self.log_dupes_report()
        super().on_close()
        self.seen.close()
        self.flush_files()
        self._remove_pending()
        if self.persist_items_queue_on_disk:
            # close and delete the temporary SqliteDict files backing the output queue buckets.
            for sources in self.items_queue.values():
                for bucket in sources.values():
                    disk_bucket = cast(Any, bucket)   # a SqliteDict when persist_items_queue_on_disk is set
                    fname = disk_bucket.filename
                    disk_bucket.close()
                    try:
                        os.remove(fname)
                    except OSError:
                        pass

    def flush_files(self):
        for slot, sources in self.items_queue.items():
            for source in list(sources.keys()):
                if len(sources[source]) > 0:
                    self.send_file(slot, source)

    def _remove_pending(self):
        to_remove = [k for k, v in self.pending_inputs_to_remove.items() if not v]
        self.remove_inputs(to_remove)
        for iname in to_remove:
            self.pending_inputs_to_remove.pop(iname)
        if to_remove:
            # Persist stats now, coupled with consumption: a consumed input is not reprocessed, so if the job
            # is later killed before its next periodic/close stats upload, the delivery stats of these inputs
            # would otherwise be lost — leaving a monitor with no stats for jobs that were in fact delivered.
            self.upload_stats()

    def _remove_pending_after_each_input(self) -> bool:
        """Whether to sweep fully-flushed inputs (consuming them) after each processed input, instead of only
        once per loop. Default False. Input subclasses that flush after every input override this so those
        inputs are consumed as soon as their output is written (bounding re-processing if the job is killed
        mid-loop). It is safe because an input is only swept once all its items have been flushed."""
        return False

    @abc.abstractmethod
    def get_new_inputs(self) -> Iterable[Tuple[InputSource, PROCESS_INPUT_ARGS_TYPE]]:
        """
        - Implement here the logic to generate all inputs.
        - Returns an iterable of 2-tuples, each one containing the source itself and a tuple of positional arguments
          in order to be passed to process_input (can be empty).
        """

    @abc.abstractmethod
    def process_input(self, inputsrc: InputSource, args: PROCESS_INPUT_ARGS_TYPE) -> bool:
        """
        iterate over items in the input and call self.process_item() for each one.
        Returns True if the input has been succesfully processed.

        args received will depend on the specific implementation of get_new_inputs(), that is PROCESS_INPUT_ARGS_TYPE.
        """

    def _issuer_workflow_loop(self) -> int:
        """
        Iterates over the items for each one, and call self.process_input()
        for each of them.
        Returns number of new inputs processed.
        """
        new_inputs_count = 0
        for inputsrc, args in self.get_new_inputs():
            if self.process_input(inputsrc, args):
                new_inputs_count += 1
            if inputsrc not in self.pending_inputs_to_remove:  # input with no new items
                self.remove_inputs([inputsrc])
            elif self._remove_pending_after_each_input():
                # its items were just flushed (e.g. flush_on_each_input), so consume it now (which also
                # uploads stats) rather than waiting for the end-of-loop sweep.
                self._remove_pending()
            if new_inputs_count == self.max_inputs_per_loop:
                break
        return new_inputs_count

    def load_last_outputs(
        self,
        output_folders: Tuple[str, ...],
        prefix: str = "",
        basename_re: Optional[str] = None,
        id_field: Tuple[str, ...] = ("id",),
    ):
        """
        Load ids from the last LOAD_DELIVERED_IDS_DAYS days
        output_folders: a tuple containing all output folders from where to read the output files. Typically
                        it is only the issuer output folder, but in some applications with additional post
                        processing components (other issuers downstream), it can also be the output of them.
        prefix: only select files with the given prefix inside the target folders.
        basename_re: only select file names that matches the given regular expression.
        id_field: the field names to use as the unique identifier for each record, for deduplication purposes.
                  By default, it is ("id",). Each provided is tried in order until a match is found in the record.
                  If no match is found, the record is skipped.

        Each file is dated by the _YYYYmmddTHHMMSS timestamp in its name. Following the batch filename standard,
        the name must start with a source (or slot) designation followed by an underscore before the timestamp:
        files whose name starts with the bare timestamp are skipped.

        With ids_cache_folder set, the ids cache files (with the same prefix) are read first, and then only the output
        files that no cache file covers: an output file is covered by name, in whichever of the output folders it is
        now, so one moved downstream keeping its name stays covered. The ids of the uncovered output files, and those
        of the cache files with fewer than ids_cache_merge_size ids, are written to new cache files of about that
        many ids, each uploaded as soon as it fills: a reload stopped midway keeps what it cached. A cache file is
        dated by the newest output file it covers.
        """
        dtnow = datetime.utcnow()

        def in_window(basename: str) -> bool:
            if (m := TSTAMP_RE.search(basename)) is None:
                return False
            dt = dateparser.parse(m.group(), date_formats=("_%Y%m%dT%H%M%S",))
            return dt is not None and dtnow - dt <= timedelta(days=self.LOAD_DELIVERED_IDS_DAYS)

        count = 0
        covered: Set[str] = set()
        threads = max(1, self.load_last_outputs_threads)
        progress = _ReloadProgress(self.load_last_outputs_log_interval)
        with tempfile.TemporaryDirectory(dir=".") as tmpdir, ThreadPoolExecutor(threads) as executor:
            merger: Optional[_IdsCacheMerger] = None
            if self.ids_cache_folder is not None:
                merger = _IdsCacheMerger(
                    self.fshelper, self.ids_cache_folder, prefix, self.ids_cache_merge_size, tmpdir
                )
                count += self._load_ids_cache(executor, tmpdir, prefix, in_window, covered, merger, progress)

            def output_files() -> Iterator[str]:
                skipped = 0
                for output_folder in output_folders:
                    output_folder = os.path.join(output_folder, prefix)
                    LOGGER.info(f"Reading output folder {output_folder!r}...")
                    for fname in self.fshelper.list_path(output_folder):
                        basename = os.path.basename(fname)
                        if basename_re is not None and re.match(basename_re, basename) is None:
                            continue
                        if not in_window(basename):
                            continue
                        if basename in covered:
                            skipped += 1
                            continue
                        yield fname
                if merger is not None:
                    LOGGER.info(f"Skipped {skipped} output files covered by the ids cache.")

            for fname, localfile in self._download_ahead(executor, tmpdir, output_files()):
                if localfile is None:
                    continue
                file_count, sources = self._load_ids_from_file(localfile, id_field, merger)
                count += file_count
                progress.loaded(fname, file_count)
                if merger is not None:
                    basename = os.path.basename(fname)
                    # the same basename may be listed in several folders (a batch moved between them)
                    covered.add(basename)
                    merger.add_input([basename], sources)
            if merger is not None:
                merger.close()
                LOGGER.info(f"Wrote {merger.written} merged ids cache files.")
        self.__loaded_delivered = True
        LOGGER.info(f"Loaded {count} seen ids.")

    def _load_ids_cache(
        self,
        executor: ThreadPoolExecutor,
        tmpdir: str,
        prefix: str,
        in_window,
        covered: Set[str],
        merger: _IdsCacheMerger,
        progress: _ReloadProgress,
    ) -> int:
        assert self.ids_cache_folder is not None
        cache_folder = os.path.join(self.ids_cache_folder, prefix)
        LOGGER.info(f"Reading ids cache folder {cache_folder!r}...")
        cache_files = [
            fname
            for fname in self.fshelper.list_path(cache_folder)
            if fname.endswith(IDS_CACHE_SUFFIX) and in_window(os.path.basename(fname))
        ]
        LOGGER.info(f"Found {len(cache_files)} ids cache files.")
        count = 0
        for fname, localfile in self._download_ahead(executor, tmpdir, cache_files):
            file_count = self._load_ids_cache_file(fname, localfile, covered, merger)
            count += file_count
            if localfile is not None:
                progress.loaded(fname, file_count)
        return count

    def _load_ids_cache_file(
        self, fname: str, localfile: Optional[str], covered: Set[str], merger: _IdsCacheMerger
    ) -> int:
        if localfile is None:
            return 0
        with gzip.open(localfile, "rt") as r:
            header = json.loads(r.readline())
            merge = header["count"] < self.ids_cache_merge_size
            for line in r:
                id_ = line.rstrip("\n")
                self.seen.add(id_)
                if merge:
                    merger.write_id(id_)
        os.remove(localfile)
        covered.update(header["covers"])
        self.stats.inc_value("urls/seen", header["count"])
        for source, source_count in header["sources"].items():
            self.stats.inc_value(f"urls/seen/{source}", source_count)
        if merge:
            merger.add_input(header["covers"], header["sources"], remove=fname)
        return header["count"]

    def _download_ahead(
        self, executor: ThreadPoolExecutor, tmpdir: str, fnames: Iterable[str]
    ) -> Iterator[Tuple[str, Optional[str]]]:
        """
        Yields (fname, local file) in the order of fnames, the local file being None if fname could not be
        downloaded. Downloads run ahead in the threads, while their ids are added by the caller, in the main thread:
        the dedupe filter is not thread safe. The window bounds how many downloaded files wait on disk.
        """
        window = 2 * max(1, self.load_last_outputs_threads)
        pending: Deque[Tuple[str, Future[Optional[str]]]] = deque()
        for fname in fnames:
            # unique local names: the same basename may be listed in several folders
            dest = os.path.join(tmpdir, f"{uuid4().hex}_{os.path.basename(fname)}")
            pending.append((fname, executor.submit(self._download_last_output, fname, dest)))
            if len(pending) >= window:
                done, future = pending.popleft()
                yield done, future.result()
        while pending:
            done, future = pending.popleft()
            yield done, future.result()

    def _download_last_output(self, fname: str, dest: str) -> Optional[str]:
        try:
            self.fshelper.download_file(fname, dest)
        except Exception:
            LOGGER.info(f"{fname} is not anymore there.")
            return None
        return dest

    def _load_ids_from_file(
        self, localfile: str, id_field: Tuple[str, ...], merger: Optional[_IdsCacheMerger] = None
    ) -> Tuple[int, Counter]:
        count = 0
        repeated = 0
        sources: Counter = Counter()
        with gzip.open(localfile) as r:
            for line in r:
                rec = json.loads(line)
                for field in id_field:
                    if field in rec:
                        id_ = rec[field]
                        break
                else:
                    continue
                if merger is not None:
                    # Cache each id once. An id already loaded came from a cache file or from an earlier output file
                    # (e.g. the same items moved downstream under another file name). An id the filter wrongly reports
                    # as loaded (a false positive) is left out of the cache, but nothing is lost: its bits were set by
                    # ids loaded before it, which are all cached, and a bloom filter has no false negatives, so every
                    # later reload reports it again. Unless the filter is resized (MAX_ITEMS, ERRORS_RATE change the
                    # bits probed), or the ids that set its bits leave the LOAD_DELIVERED_IDS_DAYS window before it
                    # would. The check costs time instead: a new id has its hashes computed twice (check, then add),
                    # about 10-15% more filter time. That is noticeable only on the first reload, which caches the
                    # whole output history; later ones check only the output files written since the previous reload.
                    if id_ in self.seen:
                        repeated += 1
                        continue
                    merger.write_id(id_)
                self.seen.add(id_)
                if "source" in rec:
                    self.stats.inc_value(f"urls/seen/{rec['source']}")
                    sources[rec["source"]] += 1
                self.stats.inc_value("urls/seen")
                count += 1
        os.remove(localfile)
        if repeated:
            self.stats.inc_value("urls/reload_repeated", repeated)
        return count, sources

    def on_start(self):
        super().on_start()
        if hasattr(self, "LOAD_DELIVERED_IDS_DAYS") and not self.__loaded_delivered:
            raise AssertionError("You set LOAD_DELIVERED_IDS_DAYS but load_last_outputs() was never called on init.")

    def workflow_loop(self) -> bool:
        new_inputs = self._issuer_workflow_loop()
        if new_inputs:
            self.stats.inc_value("inputs/processed", new_inputs)
            for name, total in self.totalcounters.items():
                self.stats.set_value(
                    f"urls/dupesrate/{name}",
                    round(self.dupescounters[name] / total, 2),
                )
            total_dupes = 0
            for spidername, count in self.dupescounters.items():
                canonical_name = self.get_canonical_spidername(SpiderName(spidername))
                if spidername == canonical_name:
                    total_dupes += count
            if self.processed_count:
                self.stats.set_value("urls/dupesrate", round(total_dupes / self.processed_count, 2))
        else:
            LOGGER.info(f"No new input. Total urls read: {self.processed_count}")
            total_pending = 0
            for slot, sources_items_dict in self.items_queue.items():
                for source, items_dict in sources_items_dict.items():
                    # len(items_dict), never len(items_dict.keys()): on an on-disk bucket keys() is a generator
                    # (no len()), and it would read the whole table just to count it. len() is a COUNT(*).
                    pending_for_source = len(items_dict)
                    LOGGER.info(f"'{slot}/{source}' urls pending to be wrote: {pending_for_source}")
                    total_pending += pending_for_source
            LOGGER.info(f"Total urls pending to be wrote: {total_pending}")

        self._remove_pending()

        now = int(time.time())
        # read once per loop, and only if some source has pending items: each read lists the project running jobs.
        running_spiders: Optional[Set[SpiderName]] = None
        for slot, sources_items_dict in self.items_queue.items():
            for source in list(sources_items_dict.keys()):
                # The per-source stopped-spider partial flush only applies when output is grouped by source;
                # with a single collapsed bucket a slot's batch flushes only at default_filesize or on close.
                if self.separate_output_by_source and len(sources_items_dict[source]) > 0:
                    if running_spiders is None:
                        running_spiders = self.get_project_running_spiders(
                            canonical=True, crawlmanagers=self.source_crawlmanagers
                        )
                    if source not in running_spiders:
                        delay = now - self.running_spiders_check_time.setdefault(source, now)
                        if delay > self.min_wait_time_secs_to_flush_stopped_spiders:
                            self.send_file(slot, source)
                    else:
                        self.running_spiders_check_time.pop(source, None)

        if time.time() >= self.next_dupes_report:
            self.log_dupes_report()

        if not new_inputs and self.close_on_no_inputs:
            return False
        if self.processed_count < self.MAX_ITEMS:
            return True
        return False

    @abc.abstractmethod
    def remove_inputs(self, inputs: List[InputSource]):
        ...


class IssuerScriptWithFileSystemInput(IssuerScript[ITEMTYPE, Tuple[()]]):

    # The folder where to find the input files.
    input_folder: str

    # The folder where to move processed input files.
    # If None (default), input files will be removed instead.
    processed_folder: Union[None, str] = None

    def get_new_inputs(self) -> Iterable[Tuple[InputSource, Tuple[()]]]:
        if self.input_slot is not None:
            fprefix = os.path.join(self.input_folder, f"{self.input_slot}_")
        else:
            fprefix = os.path.join(self.input_folder, "")
        LOGGER.info(f"Reading {fprefix}")
        for fname in self.fshelper.list_path(fprefix):
            if fname in self.pending_inputs_to_remove:
                continue
            yield fname, ()

    def process_input(self, fname: InputSource, args: Tuple[()]) -> bool:
        self.fshelper.download_file(fname, "itemsin.jl.gz")
        with gzip.open("itemsin.jl.gz", "rt") as fz:
            count = 0
            for line in fz:
                ditem = json.loads(line)
                for record in self.explode_input_record(ditem):
                    item = self.adapt_input_item(record)
                    self.process_item(item, fname)
                count += 1
            LOGGER.info(f"Read {count} records from {fname}.")
        return True

    def remove_inputs(self, inputs: List[InputSource]):
        for iname in inputs:
            if self.processed_folder is None:
                self.fshelper.rm_file(iname)
                self.stats.inc_value("inputs/removed")
            else:
                self.fshelper.mv_file(iname, os.path.join(self.processed_folder, os.path.basename(iname)))
                self.stats.inc_value("inputs/moved")


class IssuerScriptWithSCJobInput(IssuerScript[ITEMTYPE, Tuple[JobDict, SpiderName, SpiderName, Type[Spider]]]):

    CONSUMED_TAG = "CONSUMED=True"

    # If True (default), stamp each read item's "source" with the canonical name of the scanned spider. Set to
    # False when the scanned spider is a secondary/post-processing stage within the pipeline (i.e. it processes
    # data coming from a primary spider): in that case the items already carry their originating source and it
    # must be conserved.
    set_item_source: bool = True

    # If True, flush the output files at the end of processing each scanned job (instead of only when a source's
    # spider stops or on close). Useful when each output batch must contain the items of a single scanned job.
    # False by default.
    flush_on_each_input: bool = False

    # If True, read only input jobs tagged with this script's own FLOW_ID (from the `--flow-id` arg, or the
    # FLOW_ID tag when running inside a workflow), so a script scheduled by a graph manager reads all and only
    # the jobs of its own workflow instance. False by default (read every matching finished job). This ports the
    # workflow-scoping the deprecated BaseDeliverScript did automatically. No-op if no flow_id is set.
    scope_input_to_flow_id: bool = False

    def __init__(self):
        self._target_type: Union[str, None] = None
        self._target_name: Union[str, None] = None
        super().__init__()
        # Cycle over the spider list so the starting source rotates across loops: when a loop is cut short at
        # max_inputs_per_loop the generator is left mid-cycle, and the next loop continues from there instead
        # of restarting at the first spider — otherwise an early source that always has pending jobs would
        # starve the later ones. It is a no-op when a single spider is targeted.
        spiders = list(self.spider_loader.list())
        self._spider_cycle = cycle(spiders)
        self._spider_count = len(spiders)
        if self.scope_input_to_flow_id and not self.flow_id:
            LOGGER.warning("scope_input_to_flow_id is set but no flow_id is available; every target job "
                           "will be read. Provide one with --flow-id or run inside a workflow.")

    def add_argparser_options(self):
        super().add_argparser_options()
        self.argparser.add_argument(
            "target",
            help="Which spiders to target. In format <type>:<name>, where type can be spider, canonical or class.",
        )

    def parse_args(self):
        args = super().parse_args()
        try:
            self._target_type, self._target_name = args.target.split(":")
        except ValueError:
            self.argparser.error("Wrong target format. Required format: <target_type>:<target name>.")
        assert self._target_type in ("spider", "canonical", "class"), f"Invalid target type: {self._target_type}"
        return args

    def get_new_inputs(self) -> Iterable[Tuple[InputSource, Tuple[JobDict, SpiderName, SpiderName, Type[Spider]]]]:
        # Visit each spider once, but starting from the cycle's current position (see __init__) so the loop's
        # starting source rotates and no source starves.
        for _ in range(self._spider_count):
            spidername = SpiderName(next(self._spider_cycle))
            canonical_name = self.get_canonical_spidername(spidername)
            spidercls = self.spider_loader.load(spidername)
            if (
                self._target_type == "spider"
                and spidername == self._target_name
                or self._target_type == "canonical"
                and canonical_name == self._target_name
                or self._target_type == "class"
                and self._target_name in [c.__name__ for c in spidercls.mro()]
            ):
                job_kwargs: Dict[str, Any] = dict(
                    spider=spidername, state=["finished"], meta=["spider_args"], lacks_tag=self.CONSUMED_TAG
                )
                if self.scope_input_to_flow_id and self.flow_id:
                    job_kwargs["has_tag"] = [f"FLOW_ID={self.flow_id}"]
                for jdict in self.get_jobs(**job_kwargs):
                    if jdict["key"] in self.pending_inputs_to_remove:
                        continue
                    yield InputSource(jdict["key"]), (jdict, spidername, canonical_name, spidercls)

    def remove_inputs(self, jobkeys: List[InputSource]):
        count = 0
        for count, jk in enumerate(jobkeys, start=1):
            self.add_job_tags(JobKey(jk), [self.CONSUMED_TAG])
            self.stats.inc_value("inputs/tagged")
            if count % 100 == 0:
                LOGGER.info(f"Tagged {count} input jobs.")
        LOGGER.info(f"Tagged a total of {count} input jobs.")

    def post_process_input_items(
        self, spider_job: Job, args: Tuple[JobDict, SpiderName, SpiderName, Type[Spider]]
    ):
        """Hook called once per scanned job, after all its items have been read (and processed via
        process_item()) and before the optional per-job flush. Default: no-op.

        `spider_job` is the just-read Scrapy Cloud job — use its metadata / key / items (the job key is
        also available as args[0]["key"]).

        Override it to run any per-job finalization. For example: the accumulate-then-merge pattern (an
        issuer that accumulates items in process_item() instead of issuing them inline merges them and
        issue_item()s the combined records here; combined with flush_on_each_input=True they are written
        as a single output file per scanned job), or to aggregate the scanned job's stats — mix in
        SpiderStatsAggregatorMixin and call self.aggregate_spider_stats(...) here."""

    def process_input(self, jkey: InputSource, args: Tuple[JobDict, SpiderName, SpiderName, Type[Spider]]) -> bool:
        LOGGER.info(f"Reading job {jkey}...")
        spider_job = self.get_job(JobKey(jkey))
        canonical_name = args[2]
        for ditem in spider_job.items.iter():
            for record in self.explode_input_record(ditem):
                item = self.adapt_input_item(record)
                try:
                    if self.set_item_source:
                        item["source"] = Source(canonical_name)
                    self.process_item(item, jkey)
                except Exception as e:
                    LOGGER.error("Error processing item: %s", e)
                    continue
        self.post_process_input_items(spider_job, args)
        if self.flush_on_each_input:
            self.flush_files()
        return True

    def _remove_pending_after_each_input(self) -> bool:
        # when flushing per job, each job's items are fully written by the time process_input() returns, so
        # the loop can consume it immediately instead of waiting for the end-of-loop sweep.
        return self.flush_on_each_input
