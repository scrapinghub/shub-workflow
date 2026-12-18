Mayor versions changes
======================

W.X.Y.Z

W - Package version
X - Major version. Introduces backward incompatibilities.
Y - Minor version. Introduces new features.
Z - Micro version. Fixes and improvements. Sometimes incremental new sub features on a new feature added within same minor version

Fixes and performance improvements are done
along all the way and are not indicated there.

In general you can find most incompatibilities by generous using of typing hints and mypy in your project.

1.9 (From July 2022 to October 2022)
------------------------------------

Backward incompatibility issues:

- Python older than 3.8 is not supported anymore
- name attribute is now required for every subclass of WorkFlowManager (either as hardcoded attribute, or passed via command line required arguments)
- The Delivery script has been refactored. The old code is deprecated. It will be removed in future versions.

Minor version changes:

- 1.9.0 crawlmanager `bad_outcome_hook()`
- 1.9.1 crawlmanager ability to resume
- 1.9.2 implicit crawlmanager resumability via flow id (before a command line option was required)
- 1.9.3 performance improvements
- 1.9.4 name attribute logic fixes
- 1.9.5 delivery script refactor, old delivery code deprecated.
- 1.9.6 diverse fixes and improvements in base script, added `get_jobs_with_tags()` method.
- 1.9.7 refactors and new s3 helper method

1.10 (From October 2022 to April 2023)
--------------------------------------

Backward incompatibility issues:

- Backward incompatibilities may come from the massive introduction of typing hints and fixes in types consistencies, specially when you override some methods.
  Many of the incompatibities you may find can be seen in advance by using mypy in your project and using typing abundantly in the classes that
  use shub-workflow.

Minor version changes:

- 1.10.1 continuation of typing hints massive adoption
- 1.10.2 continuation of typing hints massive adoptio
- 1.10.3 new BaseLoopScript class
- 1.10.4 `script_args()` context manager
- 1.10.5 some refactor and improvements in new delivery script.
- 1.10.6 crawl manager new async schedule mode
- 1.10.7 crawl manager extension of async scheduling
- 1.10.8 max running time for all scripts
- 1.10.9 performance improvements of resume feature
- 1.10.10 new method for async tagging of jobs
- 1.10.11 async tagging on delivery script
- 1.10.12 introduction of script stats
- 1.10.13 crawlmanager stats, delivery stats, AWS email utils.
- 1.10.14 graph manager ability to resume
- 1.10.15 graph manager `bad_outcome_hook()`
- 1.10.16 max running time feature on delivery script
- 1.10.17 spider loader object in base script
- 1.10.18 default implementation of `bad_outcome_hook()` on generator crawl manager
- 1.10.19 some refactoring of base script.
- 1.10.20 base script: resolve project id before parsing options
- 1.10.21 minor improvement in base script spider loader object
- 1.10.22 crawlmanager `finished_ok_hook()` method
- 1.10.23 generator crawlmanager that handle multiple spiders in same process (not good experimient, will probably be deprecated in future)

1.11 (From April 2023 to June 2023)
-----------------------------------

Backward incompatibility issues:

- Definitively removed old legacy delivery class
- Dupefilter classes moved from delivery folder into utils


Minor version changes:

- 1.11.1 replaced `bloom_filter` dependency by `bloom_filter2`
- 1.11.2 typing improvements
- 1.11.3 method for removing jobs tags
- 1.11.4 method for reading log level from kumo and use on script main() function.
- 1.11.5 added methods for working with Google Cloud Storage, with same interface than already existin ones for AWS S3
- 1.11.6 generator crawlmanager: method for computing max jobs per spider
- 1.11.7 GCS additions
- 1.11.8 typing hint updates
- 1.11.9 added support for python 3.11

1.12 (From June 2023 to September 2023)
---------------------------------------

Backward incompatibility issues:

- make installation of s3 and gcs depedencies optional (with shub-workflow[with-s3-tools] and shub-workflow[with-gcs-tools])

Minor version changes:
- 1.12.1 more typing addition and improvements, and related refactoring
- 1.12.2 generator crawlmanager: some methods for conditioning scheduling of new spider jobs
- 1.12.3 reimplementation of `upload_file` s3 util using boto3, for improved performance
- 1.12.4 improvements in job clonner class

1.13 (From September 2023 to June 2024)
---------------------------------------

Backward incompatibility issues:

- Some changes in delivery script interface

Minor version changes:
- 1.13.0 new configuration watchdog script
- 1.13.1 generator crawlmanager: added method for determining retry parameters when a job is retried from default `bad_outcome_hook()`  method
- 1.13.2 generator crawlmanager: additional featuring on multiple spiders handling
- 1.13.3 configurable retry logging via environment variables
- 1.13.4 base script: some handlers for scheduling methods
- 1.13.5 additions in GCS utils
- 1.13.6 additions in GCS utils
- 1.13.7 base script: print stats on close
- 1.13.8 avoid multiple warnings on `kumo_settings()` function. Additions in GCS utils

1.14 (From June 2024 to present)
--------------------------------

Backward incompatibility issues:

- Moved filesystem utils (S3 and GCS utils) from deliver folder into utils folder

Minor version changes:

- 1.14.0 generator crawl manager: acquire all jobs if crawlmanager doesn't have a flow id.
  Added `get_canonical_spidername()` and `get_project_running_spiders()` helper methods on base script.
  Added fshelper base script attribute for readily access to this helper tool
- 1.14.1 Added method for getting alive real time settings from ScrapyCloud
- 1.14.2 Added BaseMonitor class that is able to monitor aggregated stats on entire workflow jobs.
- 1.14.3 Mixin for provision of Sentry alert capabilities in monitor.
- 1.14.4 Monitor ratios
- 1.14.5 Finished job metadata hook
- 1.14.6 Allow to use project entry keyword in scrapinghub.yml as alternative to project numeric id, when passing command line --project-id option.
- 1.14.7 Mixin for provision of Slack alert capabilities in monitor.
- 1.14.8 Allow to load settings from SC when running script on local environment.
- 1.14.9 Added stats aggregation capabilities to crawlmanager
- 1.14.10 AlertSender class to allow both slack and sentry alerts combined.
- 1.14.11 Created SlackSender class for easier reusage of slack messaging
- 1.14.12 SlackSender: allow to send attachments
- 1.14.13 Extended monitor to be able to generate reports
- 1.14.14 Monitor improvements: `target_spider_stats` can be a regex, and allow to print report tables suitable for copy/paste over spreadsheet
- 1.14.15 Allow to tune how finished and running jobs are acquired, via a couple of new attributes
- 1.14.16 added mixin for allowing scripts to issue items on SC
- 1.14.17 fshelper: allow to get GCS object for operations like metadata set/read
- 1.14.18 monitor: allow to scan multiple SC projects
- 1.14.19 monitor: compute response status ratios
- 1.14.20 Added tool for finding/analyzing jobs stats/logs/args/items
- 1.14.21 Allow to pre set command line programs
- 1.14.22 Added crawlmanager running jobs hook
- 1.14.23 Added differentiation plot mode in scanjobs.py utility
- 1.14.24 scanjobs: allow to use wildcard as argument, add command line flags to select only spiders or only scripts,
  allow to match jobs by tag patterns, added option for continue scanning without expecting user input
- 1.14.25 scanjobs: allow to tile plots according to a specific key
- 1.14.26 Added new Issuer class (will soon deprecate deliver script)
- 1.14.27 Crawlmanager: allow to set running jobs state check order
- 1.14.28 scanjobs: allow to generate random sample from scanned items
- 1.14.29 issuer: separate file flushing code for reusage
- 1.14.30 issuer: allow to use a different item field for selecting slot
- 1.14.31 issuer: allow to optionally close issuer when there are no new inputs
- 1.14.32 issuer: allow to select specific record field when loading last outputs (deduplication status)
- 1.14.33 issuer: separate code that computes destination file name, in order to allow override
- 1.14.34 issuer: allow to adapt input item just after reading it
- 1.14.35 scanjobs: allow script argument pattern matching
- 1.14.36 monitor: allow to save stats in collection.
- 1.14.37 issuer: additional configuration flags and hooks
- 1.14.38 issuer: explode items feature
- 1.14.39 issuer: allow to target by flow id, as deprecated deliver base class
- 1.14.40: issuer: allow to mix all sources in same ouput files
- 1.14.41: issuer: allow to use disk for items buffer, in order to avoid mem issues on some use cases
- 1.14.42: issuer: allow to select other disk folders for temporal storage of items
- 1.14.43: issuer: crawl manager: added a public method for getting all the running jobs along with the spider args
- 1.14.44: new hcf frontier tool base mixin
- 1.14.45: new HCFSeedsCrawlmanager class
- 1.14.46: scanjobs script: new metadata search option
- 1.14.47: new hcf seeds writer mixin (non blocking frontier writes from a background thread per slot)
- 1.14.48: performance improvements in deduplicators cache loading
- 1.14.49: google credentials handling improvements
- 1.14.50: added helper method for detecting/alerting near expiration date of google application credential
- 1.14.51: loop scripts: add a default of 5% jitter to max running time.
- 1.14.52: monitor: allow to send alerts on bad job outcome threshold
- 1.14.53: issuers: print a periodic report of read vs wrote per source
