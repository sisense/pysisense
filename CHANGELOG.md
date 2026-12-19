# Changelog

All notable changes to `pysisense` are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows
[Semantic Versioning](https://semver.org/) — breaking changes land only in a major release.

## [Unreleased]

_Nothing yet._

## [2.4.0] — 2026-12-19

### Added

- **`Migration` migrates custom-code notebooks, folders, Blox actions, data security, saved
  formulas, and saved filters.** `migrate_notebooks`, `migrate_all_notebooks`, `migrate_folders`, `migrate_all_folders`, `migrate_blox_actions`, `migrate_all_blox_actions`, `migrate_datasecurity`, `migrate_all_datasecurity`, `migrate_saved_formulas`, `migrate_all_saved_formulas`, `migrate_saved_filters`, `migrate_all_saved_filters`: the methods
  that used to exist only on `MergeTool`, with the same parameters and results.
- **`Migration` gains `*_v2` methods for groups, users, data models, and dashboards:**
  `migrate_groups_v2`, `migrate_all_groups_v2`, `migrate_users_v2`, `migrate_all_users_v2`, `migrate_dashboards_v2`, `migrate_all_dashboards_v2`, `migrate_datamodels_v2`, `migrate_all_datamodels_v2`. They check the target before
  writing (`action="skip"` by default), handle each item on its own, and return the standard
  migration result (`ok`, `status`, `succeeded`, `skipped`, `failed`, the counts, and `error` when
  the run could not start). They also carry the options only the old methods had:
  `republish`, `migrate_share`, and `change_ownership` on dashboards, `new_title` on data models.
  Each result also carries a `meta` dict with the counters the old methods reported (for example
  `eligible_count`, `skipped_super_count`, `missing_role_mappings_count`, export/import/share
  counters) and `warnings` for problems that did not fail an item.
- **`SisenseScript.to_dict()`** returns `title`, `url`, `type` (`None` for dashboard scripts) and
  the raw `script`, unchanged, for the objects `get_dashboard_script` and `get_widget_script` return.
- **`Dashboard.find_scripts`** finds every dashboard script and widget script, one row per script
  (`dashboard_id`, `dashboard_title`, `level`, widget id/title/type, `line_count`, optionally the
  `script`), across the visible dashboards, every dashboard (`listing="admin"`), or named ones.
  Dashboards are exported 20 per request; one that cannot be read is listed in `errors`.
- **`Dashboard.import_dashboards_bulk`** takes an optional `republish` flag, which adds
  `republish=true` to the import request. The default leaves the request unchanged.

### Changed

- The `dev` extra and dependency group install `pre-commit` only on Python 3.11 and later. On
  Python 3.10 its dependency chain needs a `filelock` release that has known issues fixed only in
  versions requiring 3.11. The package itself still supports Python 3.10.
- **`Dashboard.get_all_dashboards` reads the admin listing page by page** (`limit`/`skip`, 50 per
  page) until a page comes back short, so large instances are returned in full instead of only
  what one request returned. A dashboard returned by an earlier page is not repeated. A failure on
  any page returns the error dict, never a partial list. The method sends `limit` and `skip` query
  parameters it did not send before; its signature and return shape are unchanged.

### Fixed

- **`Dashboard.add_dashboard_script` and `add_widget_script` accept JavaScript that starts with
  `{`.** Any string starting with `{` used to be parsed as JSON, so a script opening with a block
  was refused as "must be a valid JSON string". Now a string that parses as a JSON object is sent
  as-is and any other string is wrapped as `{"script": ...}`. Only a string that starts like
  `{"script": ...` but is not valid JSON is still refused.
- **Names and titles sent in a URL are now URL-encoded.** A name containing `#`, `&`, `+` or `?`
  broke the request: `#` cut off the rest of the URL, and the others split or changed the query.
  Affected: `Dashboard.get_dashboard_by_name` (and the title lookup behind every method that
  accepts a dashboard title), `DataModel.get_datamodel`, `DataModel.get_connection`,
  `DataModel.import_datamodel_schema` (`newTitle` on `action="duplicate"`, which
  `Migration.migrate_datamodels_v2` uses), `AccessManagement.create_schedule_build`, and
  `DataModel.get_data` (the model name in the path and the SQL in `query`).
- **Data model titles, table and column names in URL paths are URL-encoded too.** A `#`, `?`, `/`
  or `%` in a title broke these requests: data security reads and writes (`get_datasecurity*`,
  `update_datasecurity`, `set_live_datasecurity_add_many`, and `delete_datasecurity`, which also
  encodes the table and column), `get_datamodel_permissions_extract`,
  `update_datamodel_permissions_extract`, `Queries.elasticube_run_jaql_query`,
  `Queries.elasticubes_run_jaql_csv`, the SQL translation in
  `DataModel.analyze_perspective_requirements`, `WellCheck.check_datamodel_rls_datatypes`, and the
  title-or-id lookups in `resolve_datamodel_reference` and the dashboard datasource checks.
  Deprecated methods keep their old behaviour.
- **`DataModel.get_data` reports SQL errors instead of returning an empty list.** Sisense answers a
  query that does not compile, or names an unknown table or data model, with HTTP 200 and an error
  body, which `get_data` read as "no rows". It now returns
  `{"ok": False, "error": "SQL query on DataModel '<name>' failed: <reason>"}`. The many-to-many
  check in `WellCheck` reads both error bodies the endpoint sends; one of them used to come out as
  "unrecognized error body".

- **`Blox.get_blox_actions` returns the plain error dict on failure**, not a one-item list
  (`[{"ok": False, ...}]`). `save_blox_action` and `delete_blox_action` now carry the Sisense reason
  and `status_code` in their errors, and no longer fail when a successful answer is not JSON.
- **`Migration.migrate_blox_actions` stops when it cannot list the target's actions.** It used to
  continue as if the target had none, so existing actions were not seen as conflicts.
- **`Dashboard.find_widgets_by_type` no longer returns `[]` when it could not search.** A failed
  dashboard listing, or a search where no dashboard could be resolved or read, returns the standard
  error dict. A partial failure still returns the matches found.
- **`Dashboard.find_widgets_by_type` can read widgets with admin access again.** It sent
  `adminAccess=true` to `GET /api/v1/dashboards/{id}/widgets`, which rejects it with HTTP 422, so
  every dashboard was skipped and the search always came back empty. It now uses
  `GET /api/dashboards/{id}/widgets?adminAccess=true`.
- **`Blox.get_blox_widget_style` and `update_blox_widget_style` work with admin access again.** They
  read the widget from `GET /api/v1/dashboards/{id}/widgets/{widget_id}?adminAccess=true`, which
  answers HTTP 422, so both always failed. They now read it from
  `GET /api/dashboards/{id}/widgets/{widget_id}?adminAccess=true`.

### Deprecated

- **`Migration.migrate_groups`, `migrate_all_groups`, `migrate_users`, `migrate_all_users`,
  `migrate_dashboards`, `migrate_all_dashboards`, `migrate_datamodels`, `migrate_all_datamodels`**
  emit a `DeprecationWarning` pointing at their `*_v2` replacement. They still work and return
  exactly what they did before. **The replacements take different parameters and return a
  different result shape**: see `docs/upgrading.md` before switching. They are removed in the next
  major release, when the `*_v2` methods take the plain names.
- **Every `MergeTool` method** emits a `DeprecationWarning` pointing at the `Migration` method that
  runs the same code, with the same parameters and result (`migrate_groups` →
  `Migration.migrate_groups_v2`, `migrate_folders` → `Migration.migrate_folders`, …). `MergeTool`
  is removed in the next major release.

  `MergeTool` results gain two keys: `meta` (per-step counters and `warnings`) on every result, and
  `error` when a run cannot start. Each `MergeTool` method now runs through a `Migration` built on
  the same clients, so overriding `_emit` on a `MergeTool` instance no longer receives progress
  events: pass the `emit` callback instead. Subclasses that override `MergeTool`'s methods or
  private helpers no longer change what the `migrate_all_*` methods do.
- **Silencing the warnings.** Test suites that turn warnings into errors (`python -W error`, or
  `filterwarnings = ["error"]` in pytest) now fail on these calls. Until you switch, filter them:
  `warnings.filterwarnings("ignore", message=r"use (Migration\.)?migrate_", category=DeprecationWarning)`.

**Downstream generators:**

- Methods deprecated (old → new): `Migration.<name>` → `Migration.<name>_v2` for the eight names
  above (**different signatures**; do not map calls across automatically). `MergeTool.<name>` →
  `Migration.<name>_v2` for the same eight, and `MergeTool.<name>` → `Migration.<name>` for the
  other twelve (identical signatures). Each `MergeTool` method is decorated with `@deprecated`
  and keeps the exact signature of the `Migration` method it calls.
- **New `__deprecated__` message form:** `MergeTool`'s markers read `"use Migration.<method>"`,
  naming the facade that holds the replacement. Until now every marker was `"use <method>"` on the
  same class. Tooling that resolves the replacement from the message must accept the dotted form.
- New methods on `Migration`: the twelve and the eight `*_v2` above. Params with `Literal` enums:
  `action: Literal["skip", "overwrite", "duplicate"]` on every new method. No new TypedDict contracts.
- `Dashboard.import_dashboards_bulk` gained `republish: bool = False`.
- Return values gained keys: every `MergeTool` result now carries `meta`, plus `error` when a run
  cannot start. **Consumers matching exact key sets must widen.** No keys were removed.

## [2.3.4] — 2026-12-18

### Fixed

- **The jump-to-dashboard count in `WellCheck` no longer risks slow regex backtracking.** The
  pattern that detects a `dashboardIds: [ ... ]` list in a widget script is rewritten so each
  character can match only one way. It matches the same well-formed lists as before.

### Changed

- Development dependencies updated in `uv.lock`: filelock, virtualenv, python-discovery, gitpython
  and certifi. They are not runtime dependencies of the package.

## [2.3.3] — 2026-10-02

### Fixed

- **The first call after a few idle minutes no longer fails with "no response … connection
  failed".** A NAT gateway or proxy between the client and Sisense drops idle keep-alive
  connections without closing them; the pooled connection then dies with `RemoteDisconnected`
  before the server saw the request. Two changes: every pooled socket now has TCP keepalive
  (probe after 60 s idle, then every 30 s), which keeps the mapping alive so connections do not
  go stale; and the retry policy allows one retry on connection errors and one on read errors
  (`connect=1`, `read=1`, previously both 0). urllib3 applies read retries to idempotent methods
  only, so a POST is never sent twice; POST is protected by the keepalive. Seen on an EC2 host
  without a public IP behind an AWS NAT gateway (350 s idle timeout).

**Downstream generators:** no introspection-surface changes.

## [2.3.2] — 2026-10-02

### Fixed

- **`elasticubes_run_jaql_csv` failed on every call with HTTP 400 `"undefined" is not valid JSON`.**
  `POST /api/datasources/{name}/jaql/csv` does not read a JSON request body. Like the Sisense UI's
  CSV export, it reads the JAQL from a URL-encoded form field named `data`. The method sent the
  payload as JSON, so the server found no `data` field and refused the request. The JAQL dict is now
  serialised into that form field. Verified live against a Sisense Linux instance: the same JAQL
  that returned 400 as a JSON body returns `text/csv` rows as a form field. Callers pass the same
  dict as before; only the wire encoding changed.

- **`SisenseClient.post` accepts an optional `form=` argument** for the few endpoints that read
  URL-encoded form input instead of JSON. It sets `Content-Type: application/x-www-form-urlencoded`
  for that request only, is mutually exclusive with `data=`, and is redacted in debug logs like a
  JSON body. Existing calls are unchanged.

**Downstream generators:** no introspection-surface changes. No methods renamed, no params gained
TypedDict contracts or `Literal` enums, no return-value shape changes. `elasticubes_run_jaql_csv`
keeps its signature and return type; only its docstring text changed.

## [2.3.1] — 2026-09-23

### Changed

- **`analyze_perspective_requirements` takes the tables a query needs from its translated SQL, not
  from the relation graph.** A widget names only the fields someone put on it; the tables the engine
  joins through to connect them, and their key columns, are decided at query time and appear nowhere
  until the query is written out. The method used to reconstruct them by walking the relations and
  keeping the shortest path, which is an assumption: a model where two tables are joined both in two
  steps and in three has no guarantee the engine takes the short one, and nothing verified it. Every
  widget's query is now translated and the model tables the SQL names are what `perspective_tables`
  keeps, together with the key columns of the relations between them. A pair the SQL cannot account
  for, because no query translated or none names a table on a shortest path, still falls back to the
  relations with every shortest path kept, so nothing regresses when translation is unavailable.

- **`perspective_tables_all_paths` is now the relations-only answer**, the superset you would get
  without consulting any SQL, rather than "the same with every equally short path kept". It is still
  always a superset of `perspective_tables`, and `tables_required_all_paths` /
  `columns_required_all_paths` still count it, so callers reading it as the conservative fallback see
  no change.

- **A join route is reported as in use only when it can be proved.** A middle table appearing in the
  SQL shows it was the bridge only when nothing else in the query needed it. Where every candidate is
  required anyway — `changes_tables: false` — its presence says nothing about that pair, so `resolved`
  is now `false` and every `in_use` is `null` instead of marking routes that may simply have been in
  the query for their own reasons. Nothing is lost: those are exactly the pairs where all candidates
  are kept regardless. Verified live, a query joining two tables through one bridge still names a
  second, unrelated table when another field needs it.

- Every widget is now translated, rather than only those behind an ambiguous pair, so the method makes
  roughly one `POST /api/datasources/{model}/jaql/sql` call per widget. Translations are cached per
  widget within a call.


## [2.3.0] — 2026-09-23

### Added

- **`Git` — Sisense Git Integration.** A new top-level facade covering projects, branches, commits and
  the remote. Projects: `get_git_projects`, `get_git_project`, `resolve_git_project_reference`,
  `get_git_project_status`, `unlock_git_project`, `sync_git_project`, `discard_git_project_changes`.
  Branches: `get_git_branches`, `get_git_branch`, `create_git_branch`, `checkout_git_branch`. Commits:
  `get_git_commits`, `get_git_commit`, `create_git_commit`, `checkout_git_commit`. Remote: `git_fetch`,
  `git_pull`, `git_push`. Comes with `docs/git.md` and `examples/git_example.md`. (#96)

### Fixed

- **`analyze_perspective_requirements` counted nothing for a dashboard whose two copies sit on
  different datasources.** Dashboards are discovered from `GET /api/v1/dashboards/admin`, which
  always describes the owner's copy, but under Dashboard Co-Authoring the copy that is read is the
  shared one, and the datasource is per copy. The datasource title from the listing was then used to
  decide which widgets belong to the model, so when the shared copy sat on a perspective while the
  owner's copy sat on the root model, every widget looked foreign and the analysis reported the
  dashboard as analysed with zero columns and raised no warning. The scope now comes from the copy
  that was opened, and a reference is kept when it belongs to the model or to any perspective over
  it, so a dashboard whose widgets are split between the two is fully counted. A dashboard whose
  widgets all query something else contributes no columns and is now reported as
  `dashboard_on_other_datasource` instead of passing silently.

- **`get_unused_columns_bulk` reported columns in active use as unused.** It found dashboards from
  the listing, which names the owner's copy, then read the shared copy and matched its widgets
  against the name from the listing, so under Dashboard Co-Authoring a dashboard whose two copies
  named different datasources contributed nothing. It also swept only the given datasource, and the
  listing never names a perspective, so dashboards on a perspective were unreachable from either
  side. A data model and a perspective over it stay separate datasources: a dashboard counts for the
  one its shared copy names and for no other. To find the dashboards worth opening, the model and
  every perspective over it are now swept, and the copy that is read decides which one each
  dashboard belongs to; dashboards excluded that way are logged with their datasource. With the
  feature off there is a single copy and the behaviour is unchanged.

- **`widgets_on_other_datasources[].datasource` was lower-cased.** It carried the comparison form of
  the title rather than the spelling Sisense records, so a perspective named `Governance_Optimized_AI`
  was reported as `governance_optimized_ai`. It now reads as written.

### Changed

- **`join_path_choices` reports every pair of tables joinable more than one way.** It listed only the
  pairs where picking a path would change which tables the perspective keeps, so on a model where
  every table is used by a dashboard anyway it came back empty — a confident `[]` about a model whose
  dimensions are each joinable five ways. Every multi-path pair is now listed, with a new
  `changes_tables` key saying whether the choice moves any table. Only pairs with `changes_tables`
  true are acted on: they alone drive `perspective_tables` and `perspective_tables_all_paths`, and
  they alone raise `ambiguous_join_path`. A pair that changes nothing is reported and left alone,
  since narrowing it to the path in use would drop the other paths' join columns and with them their
  relations. The two table lists and both `*_all_paths` counters keep their meaning, and the warning
  count no longer equals the number of unresolved entries in the list.

- **`deploy_datamodel` and `create_schedule_build` lead with what they do.** `deploy_datamodel`
  opened with "Deploy (build or publish) the specified data model based on its type", which names
  the action nobody uses for it and puts "build" in brackets; it now reads "Build (run) an ElastiCube or
  publish a live data model, and optionally wait for it to finish". `create_schedule_build`
  opened with "Create a schedule build for a DataModel", which reads as though it builds something;
  it now reads "Schedule a recurring build for an ElastiCube", and its description states that the
  call stores a schedule and starts no build. No signature, behaviour or return shape changed.

### For downstream tool generators

- The summary lines of `DataModel.deploy_datamodel` and `AccessManagement.create_schedule_build`
  changed, and so did the `build` entry in `DataModel`'s `Modules` docstring. Any generator that
  caches or embeds these descriptions must regenerate them. Nothing else about either method moved.

- New facade class `Git` in `pysisense.FACADES`, with a new `GitHttpsCredentialsPayload` TypedDict
  (`username`, `password` required; `save` optional). Generators iterating `FACADES` pick it up
  automatically; anything with a hard-coded class list must add it.

- `join_path_choices[]` gains `changes_tables` (bool). Consumers matching exact key sets must widen.
  `paths[].in_use` can be true on more than one path of the same pair; render it as a set rather than
  a single winner. `via` is a list of intermediate tables in order, not a single table name.

## [2.2.0] — 2026-09-21

### Fixed

- **`check_pivot_widget_fields` and `check_datamodel_island_tables` no longer answer "clean" with an
  empty list.** Both returned only the offending items, so a caller could not tell "all pivots are
  within the limit" from "no pivot widgets found" from "the dashboard could not be read", and an
  exported CSV was simply empty. Like the other WellCheck checks they now return every inspected
  item with its flag: one row per pivot widget with `has_more_fields` true or false, one row per
  table with `relation` yes or no. A dashboard or model that cannot be resolved or read is a row
  with `status: "error"` and the message in `error`; a missing or empty reference list returns the
  standard error dict instead of `[]`. Rows gain `status` and `error`.

- **`check_datamodel_m2m_relationships` no longer misses or misreports many-to-many joins.** It
  required two or more duplicated key values per side (a side with exactly one repeating key was
  treated as unique), tested each column of a composite key on its own (a unique Year+Region key
  looked many-to-many because each column repeats), and reported any failed query — an unbuilt
  cube, a live source rejecting the SQL, the engine's HTTP-200 error body — as `is_m2m: False`.
  It now flags a pair when any key value repeats on both sides, groups the relations between the
  same two tables into one composite key tested with a single `group by` over all its columns,
  runs one `select count(*)` per side instead of pulling every duplicated key over the wire,
  quotes identifiers for the model's dialect (square brackets for cubes, double quotes for live
  models) and URL-encodes the model title, and reports failures as `status: "error"` rows with
  the engine's message and `is_m2m: None`. A missing or empty `datamodels` argument returns the
  standard error dict instead of `[]`; an unresolvable model contributes an error row. Rows gain
  `left_columns`/`right_columns`, `left_duplicate_keys`/`right_duplicate_keys`, `status` and
  `error`; `left_column`/`right_column` now hold the joined column names for a composite key.
- **The WellCheck unit tests run in CI.** `tests/unit/unit_test_wellcheck.py` did not match
  pytest's default file pattern and was never collected; it is now `test_wellcheck.py`, and the
  orchestrator test's misnamed RLS override it hid is fixed.

- **`replace_datasource` now reaches viewers under Dashboard Co-Authoring.** With the system
  setting `dashboardCoAuthoring` on, a published dashboard is a shared copy (what viewers see)
  plus a private copy per owner, and publishing flows shared → private. The method wrote the
  private copy and published, so the owner saw the new datasource and nobody else did — and its
  "already uses" pre-check read that same private copy. It now compares against the shared copy,
  writes it first with `sharedMode=true`, verifies the shared dashboard and every widget, writes
  the owner's private copy, publishes, and verifies the shared copy again; a never-published
  dashboard (single copy) and instances with the feature off behave as before. The silent
  `adminAccess=true` retry is gone: a non-owner is refused before any write, with `owner` and
  `co_owners` named, because an administrator who is not the owner cannot read or publish the
  shared copy on this version. New `act_as_owner=False` parameter: with an administrator token it
  transfers ownership to the token's user for the duration of the change and restores ownership
  and the exact share list afterwards, even when the change or the publish fails. Result gains
  `previous_datasource_title` (the revert value), `co_authoring`, `shared_copy_updated`,
  `private_copy_updated`, `ownership_transferred_temporarily` and, when borrowed,
  `original_owner` / `ownership_restore_error`; `published` now means the shared copy was read
  back with the change.
- **Every other dashboard write follows the same rules.** `rename_dashboard`,
  `move_dashboard_to_folder`, `add_dashboard_script`, `add_widget_script`, `update_widget` and
  `Blox.update_blox_widget_style` settle ownership first (non-owners are refused with `owner` and
  `co_owners`; `act_as_owner=True` borrows and returns ownership), write the shared copy first
  with `sharedMode=true` and then the private copy where the property is per copy (title, script,
  widgets — the folder is one shared property and is written once), and republish when a shared
  copy was written. `rename_dashboard` and `move_dashboard_to_folder` fall back from `PATCH` to
  `PUT /api/dashboards/{id}` on versions without the PATCH route (this one returns 404, so both
  methods were broken there). `add_widget_script` no longer republishes with `force=true` under
  co-authoring: a forced publish empties the owner's private copy's widgets (live-observed); the
  flag is still sent when the feature is off. `executing_user` / `executing_user_id` remain as
  the older form of `act_as_owner` and are deprecated in its favour.
- **Each copy is replaced from the datasource it currently shows.** After a change made under
  borrowed ownership the owner's private copy can lag behind the shared copy; `replace_datasource`
  now names each copy's own current datasource in the swap request (a swap named after the wrong
  old datasource is silently a no-op) and skips a copy that already shows the target.
  `delete_dashboard` accepts the title of either copy.
- **The read side sees what viewers see.** `analyze_perspective_requirements`,
  `validate_dashboard_queries` and `compare_dashboard_values` read the export, which under
  co-authoring is the owner's private copy. They now read the published shared copy on its own — as
  administrator via `GET /api/dashboards/{id}?adminAccess=true`, which returns the shared copy with
  its widgets, or as owner via `sharedMode=true`. Filters, hierarchies and widgets are all per copy
  (a hierarchy added on one copy never appears on the other), so nothing is taken from the export
  for a co-authored dashboard. A shared copy neither route can read is reported, not replaced by
  the private copy: the analysis lists that dashboard under `dashboards.failed` with a
  `shared_copy_unreadable` error, and the dashboard methods return the standard error dict.
  `get_unused_columns_bulk` and `get_dashboard_columns` read the same way. `validate_dashboard_queries` and
  `compare_dashboard_values` report `dashboard_copy` (`"shared"` / `"private"`); the analysis
  reports `copy` per analysed dashboard (detailed view).

### Added

- **`Dashboard.compare_dashboard_values(dashboard, datasource_a, datasource_b)`** — run every
  widget's query, with the dashboard filters that apply to it, once against each datasource
  (up to 1000 rows a side) and compare the result sets row for row, ignoring order. Answers
  "does the dashboard show the same numbers on the perspective as on the root model". Returns
  `all_match` (true only when at least one widget was compared and none mismatched or errored),
  `compared`, `skipped`, `counts` by status and a per-widget list with `status`
  (`match`/`mismatch`/`error`/`skipped`), `rows_a`, `rows_b`, `error` and `seconds`. Fields a
  datasource does not expose are reported as `error` before any query is sent, since the engine
  stalls on them; widgets on another datasource, BloX widgets and widgets with nothing to query
  are `skipped`. Read-only.

- **`DataModel.deploy_datamodel(..., wait=False, timeout=900, poll_interval=5)`** — with
  `wait=True` the method polls `GET /api/v2/builds/{oid}` after the build is accepted until it
  reaches a final state, confirms a `done` build against the model's `lastSuccessfulBuildTime`
  (`lastPublishTime` for a live model — a failed rebuild keeps the previous build running and
  moves only `lastBuildTime`), and returns the final build object (`status: "done"`). A build
  that ends `failed` or `cancelled`, is never confirmed by the model, or does not finish within
  `timeout`, returns the standard error dict with the last build object read under `build` and
  the model's build timestamps under `model`. Without `wait` the behaviour is unchanged: the
  accepted build object with `status: null`.

### Changed

- **`analyze_perspective_requirements` warns about many-to-many joins inside the perspective.**
  Every relation between two kept tables is tested for duplicated keys on both sides (the same
  detection `check_datamodel_m2m_relationships` uses, shared through `utils`), composite keys
  as a tuple. A many-to-many pair is a `many_to_many_in_perspective` warning — always present
  in `warnings`, `0` when none — with the detail listing both tables, their join columns and the
  duplicate counts, plus a `many_to_many` list in the detailed view (`scope` marks pairs kept only
  by the all-paths variant). A pair whose SQL check failed is `many_to_many_unchecked`. Nothing is
  dropped and `errors` is untouched: a many-to-many is a modelling decision for the caller.
- **`analyze_perspective_requirements` keeps only what a perspective actually needs, and asks the
  engine which join path it uses.** A perspective evaluates custom columns and custom tables through
  its root model, so the columns a custom column reads and the tables a custom table selects from
  are no longer added (on one model this had turned 2 used columns into 24 tables and 155 columns).
  Join columns and intermediate tables are now added only between tables that meet in one query —
  a widget's own tables plus the dashboard's filter and hierarchy tables (a filter counts even for a
  widget that has switched it off, so the perspective survives the toggle) — instead of between
  every pair of used tables, so widgets on separate tables with no shared filter keep no join at
  all. Where a pair is connected by more than one equally short path through tables no dashboard
  uses, the method sends each widget's query to `POST /api/datasources/{model}/jaql/sql`
  (translation only, nothing runs) and reads which candidate tables the engine joins through:
  `perspective_tables` keeps only those paths, the new `perspective_tables_all_paths` keeps every
  path, and the new `join_path_choices` lists the pair (`from`, `to`, `needed_by`, `resolved`,
  `paths` as `{"via": [...], "in_use": ...}`). When the translation cannot be obtained or names
  none of the candidates, both lists keep every path and the pair is counted in `warnings` as
  `ambiguous_join_path`. `perspective_tables[].columns` is now always an explicit list of names.
  `summary` gains `tables_required_all_paths` and `columns_required_all_paths`. In the detailed
  view, `dependencies.columns` carries only `join_column` reasons plus an `in_use` flag,
  `dependencies.tables` lists every table kept purely as a join path in `perspective_tables` (it
  previously listed only tables kept with no columns, which a join path never is), and
  `dependencies.tables_all_paths` does the same for every path.

### For downstream tool generators

- `check_pivot_widget_fields`, `check_datamodel_island_tables`: every inspected item is now a row
  (`has_more_fields` / `relation` may be false / `"yes"`), so consumers must filter on the flag
  instead of on presence; additive row keys `status`, `error`; a missing or empty reference list
  returns the error dict (was `[]`), so the return type is `list[dict] | dict`; an unresolvable
  reference is an error row (was silently skipped).
- `analyze_perspective_requirements`: `warnings.many_to_many_in_perspective` is always present; new
  warning kind `many_to_many_unchecked`; additive detailed key `many_to_many`.
- `check_datamodel_m2m_relationships`: additive row keys `left_columns`, `right_columns`,
  `left_duplicate_keys`, `right_duplicate_keys`, `status`, `error`; `is_m2m` may now be `None`;
  `left_column`/`right_column` hold `", "`-joined names for composite keys; a missing or empty
  `datamodels` argument returns the error dict (was `[]`), so the return type is
  `list[dict] | dict`; an unresolvable model is an error row (was silently skipped).
- `replace_datasource`: additive param `act_as_owner: bool`; additive result keys
  `previous_datasource_title`, `co_authoring`, `shared_copy_updated`, `private_copy_updated`,
  `ownership_transferred_temporarily`, `original_owner`, `ownership_restore_error`; failure dicts
  may carry `owner`, `co_owners`, `shared_copy_updated`, `private_copy_updated`.
- `rename_dashboard`, `move_dashboard_to_folder`, `add_dashboard_script`, `add_widget_script`,
  `update_widget`, `Blox.update_blox_widget_style`: additive param `act_as_owner: bool`; success
  results may gain `published`, `publish_error`, `ownership_transferred_temporarily`,
  `original_owner`, `ownership_restore_error`; the script methods gain `copies_updated`; failure
  dicts may carry `owner`, `co_owners`, `copies_updated`. `executing_user` / `executing_user_id`
  are deprecated in favour of `act_as_owner` (still accepted).
- `validate_dashboard_queries`, `compare_dashboard_values`: additive result key `dashboard_copy`.
  `get_unused_columns_bulk`: a model whose dashboards' shared copies cannot be read now fails under
  `"errors"` instead of being analysed from the private copy; `get_dashboard_columns` returns the
  standard error dict in that case.
  `analyze_perspective_requirements`: additive `dashboards.analyzed[].copy` (detailed view only); new error kind
  `shared_copy_unreadable`.
- New method `Dashboard.compare_dashboard_values(dashboard: str, datasource_a: str, datasource_b: str)`.
- `analyze_perspective_requirements`: additive result keys `perspective_tables_all_paths` (list,
  always present) and `join_path_choices` (list, always present); additive `summary` keys
  `tables_required_all_paths`, `columns_required_all_paths`; additive detailed keys
  `dependencies.tables_all_paths` and `dependencies.columns[].in_use`. Consumers matching exact
  key sets must widen. `perspective_tables` remains valid to pass to `create_perspective`
  unchanged; `perspective_tables[].columns` is now always `list[str]` (never `"all"`). Dropped
  `reason` values in the detailed `dependencies.columns`: `custom_column_expression`,
  `custom_table_source`. Dropped warning kinds: `custom_column_token_unresolved`,
  `custom_table_sql_unresolved`, `custom_table_sql_column_unresolved`, `custom_table_sql_complex`,
  `custom_table_sql_no_source`. New warning kind: `ambiguous_join_path`.
- `deploy_datamodel`: additive params `wait: bool`, `timeout: float`, `poll_interval: float`.
  Failure dict gains the additive keys `build` and `model`.

## [2.1.0] — 2026-09-04

### Changed

- **`get_dashboard_columns` and `get_unused_columns_bulk` now see the whole dashboard.** The
  shared walk (`_extract_dashboard_references`) reads, in addition to dashboard filters and
  widget panel items: default filters, measured filters (`filter.by`), **drill hierarchies**
  (2,357 field references across 509 dashboards on one instance that were never counted),
  widget drill history, formulas nested inside formulas at any depth, conditional-formatting
  expressions, `jaql.dimension` wrappers, drill chains (`parent`/`through`), the `query.metadata`
  block some widgets carry, and table-widget headers — plus a safety net that keeps and flags a
  reference found anywhere else. Rows keep their shape; `source` gains the value `"hierarchy"`.
  `get_unused_columns_bulk` no longer counts widgets or filters that point at a different
  datasource than the model being analysed (a third of widgets on one instance did). A panel
  item with no `dim` no longer yields a fabricated `Unknown` / `Table` row.

### Added

- **`DataModel.get_perspectives(perspectives=None, datamodel=None, include_default=False)`** — list
  every perspective on the instance, those built over one root model, or look specific ones up by
  name or `oid`, in one method; each object also carries `datamodelTitle`. Perspectives are metadata-only views over a root data model that
  keep a subset of its tables and columns. The hidden per-model `Default` perspective is skipped
  unless asked for. Unknown references return the standard error dict plus `missing` and `results`.
- **`DataModel.analyze_perspective_requirements(datamodel, detailed=False)`** — read-only analysis of
  what a perspective over a model must keep: finds every dashboard on the model (directly, via a widget,
  or via an existing perspective), reads every field they use, resolves it against the schema (columns
  referenced by a former name are kept and flagged), adds join, custom-column and custom-table
  dependencies, and returns the model facts, the summary counts, `perspective_tables` in
  `create_perspective`'s shape, the error messages and warning counts by kind; `detailed=True` adds the
  per-dashboard (with owner and datasource), per-column, per-dependency and per-issue detail.
- **`DataModel.create_perspective(datamodel, name, tables, description="", ai_context=None)`** — create a
  perspective from table and column **names** (`PerspectiveTableSpec` list, or bare table names for all
  columns); resolved against the schema before anything is sent, refuses a duplicate name, reads the
  result back and reports any mismatch in `warnings`. The request carries the kept tables as `include`
  entries listing only the kept columns. `ai_context` fills the perspective's `aiContext`.
- **`DataModel.delete_perspective(perspective, datamodel=None)`** — delete a perspective by name or
  `oid`; the root model is untouched, the built-in `Default` is refused, and a name shared by several
  models must be disambiguated with `datamodel`.
- **`Dashboard.get_dashboards_by_datasource(datamodel, deep=False)`** — every dashboard that uses a
  model, by title or oid, including dashboards linked only through a widget (`match: "widget"`), from
  one listing call; `deep=True` also exports dashboards with an empty widget-datasource summary.
  Rows carry the owner's email, folder and last-updated time.
- **`Dashboard.duplicate_dashboard(dashboard)`** — copy of a dashboard via export + import with Sisense's
  `duplicate` action; the copy is titled `<original>_perspective_stage` so copies made for testing are
  easy to find and remove. Returns the new id, both titles and
  the widget count.
- **`Dashboard.replace_datasource(dashboard, datasource, from_datasource=None)`** — change the datasource a
  dashboard queries, e.g. from a model to a perspective over it, via Sisense's own
  `replace_datasource` route; widgets and filters on the old datasource follow, others are untouched.
  Sent as owner and read back; Sisense silently ignores a non-owner's call, so an unchanged dashboard triggers a retry with admin access, and a change that still does not apply fails with the dashboard's `owner`. A perspective
  is addressed through its root model (the datasource catalogue does not reliably list perspectives). Republishes the
  dashboard afterwards (`publish=True`) so shared viewers see the change; where only the owner may
  publish, the result carries `owner` instead of `published: True`. Returns the previous
  datasource object (for reverting), the new one, widget counts and `published`.
- **`Dashboard.delete_dashboard(dashboard_id, title)`** — delete a dashboard only when both its id and its
  exact current title match; a stale id or a renamed dashboard is refused.
- **`Dashboard.validate_dashboard_queries(dashboard, datasource=None)`** — run every widget's query
  (its own fields plus the applicable dashboard filters, including dependent levels and background
  restrictions) through `POST /api/datasources/{name}/jaql` and report per widget `ok`, `failed`
  (with Sisense's error), `unreachable` (no answer within the client timeout) or `skipped`. With
  `datasource`, widgets on the dashboard's own datasource run against that model or perspective
  instead, without changing the dashboard; fields the target does not expose are reported as `failed`
  before any query is sent, since the engine stalls on them.
- **Config from JSON or a dict, not only YAML.** `SisenseClient(config_file=...)` now accepts a
  `.yaml`/`.yml` path, a `.json` path, an `os.PathLike`, or a plain dict with the same keys.
  `Migration` and `MergeTool` gain `source_config` / `target_config` taking the same forms;
  `source_yaml` / `target_yaml` keep working as aliases. The loader is exported as
  `pysisense.load_config`. A config missing `domain` or `token` now raises a `ValueError`
  naming the key instead of a bare `KeyError`.

### Fixed

- **`publish_dashboard` no longer fails outright on Sisense versions that reject `adminAccess`.** It
  sent `adminAccess=true` by default; live-observed, this version answers 422 "must NOT have
  additional properties" to that flag, so every publish failed. It now sends the plain call first and
  retries with the flag only on a 403; a 422 on the retry yields the original 403, which is the honest
  answer (only the owner may publish). Failures go through the shared error helper.
- **Error dicts now relay Sisense's message from nested error bodies.** Sisense wraps some failures as
  `{"error": {"code": 5002, "message": "Invalid token.", "status": 401, ...}}`; the shared error helper
  read only the top level and reported `unrecognized error body (HTTP 401)`. It now looks one level
  inside `error`, so a bad token reads `Invalid token. (HTTP 401)` everywhere in the SDK, and appends the
  first `subErrors[].message` of a validation failure, e.g. `... schema validation error: must match
  pattern "^[0-9a-fA-F]{24}$" (HTTP 422)`.
- **`get_datamodel_columns` no longer returns nothing for models whose per-dataset endpoints fail, and
  no longer crashes on `null` schema entries.** It read `/schema/datasets` then `/datasets/{id}/tables`;
  live-observed, that path answers "Elasticube not found" for some models while the full schema is
  available, and a `null` in a column list raised `AttributeError`. It now reads the full schema in one
  call (identical rows on every comparable model), falls back to the per-dataset endpoints only when
  that yields nothing, and skips malformed entries. `get_unused_columns_bulk` inherits both fixes.
- **`get_unused_columns_bulk` now finds dashboards that reach the model only through a widget.** It
  discovered dashboards with the listing's `datasourceTitle` filter, which matches a dashboard's own
  datasource only; live-reproduced, a dashboard built on model B with a widget and a filter on model A
  was never examined for A, so the columns they used were reported unused. Discovery is now the same
  as `get_dashboards_by_datasource` (dashboard- and widget-level matches, case-insensitive).
- **`get_unused_columns_bulk` and `get_dashboard_columns` no longer misread field references,
  so columns that dashboards use are no longer reported unused.** Both read a field as
  `dim.strip("[]").split(".", 1)`, which assumes the table name has no dot. Any table with a
  dot in its name — every CSV upload is called `something.csv` — came out as table `T1` /
  column `csv.C1`, never matched the schema, and every such column was marked unused (82
  references across 20 of 509 dashboards on one instance). Names that begin with `[` or end
  with `]` (Sisense enforces no naming restriction and emits them raw, e.g. `[[region.col]`)
  lost the bracket the same way. The two methods now share one traversal
  (`_extract_dashboard_columns`) that reads the same places as before — dashboard filters,
  dependent filter levels, widget panel items and formula `context` — and takes each node's
  explicit `table` and `column` keys, which Sisense writes beside `dim`, parsing `dim` only as
  a fallback through a permissive candidate parser. When a name itself contains dots and only
  `dim` is available, the model's own columns decide where the table ends; a case difference
  between dashboard and model resolves to the model's spelling. The deprecated
  `get_unused_columns` alias inherits the fix. `get_dashboard_columns` rows now carry the
  column name as the model spells it, without the `" (Calendar)"` suffix Sisense appends to
  date dimensions in `dim`.
- `get_dashboard_columns` reported `widget_id` from the widget's position in the dashboard
  layout, which is wrong for any layout with more than one column; it now reports the
  widget's own `oid`.
- A filter or panel item whose `dim` is `null` crashed both walkers with `TypeError`; it is
  now skipped.
- `update_user` with an unknown email raised `KeyError` instead of returning the standard
  failure dict — the 2.0 `get_user` failure dict is never empty, so the old `if not user`
  guard never fired.
- `create_user` / `update_user` no longer modify the caller's payload dict while resolving
  `role` and `groups` to IDs, and no longer write the raw payload (which may carry
  `password`) to the debug log.
- `get_user` / `get_users_all` docstrings described `ROLE_NAME` as the raw role value; it
  keeps the 1.x display-name meaning, as the changelog and upgrade guide say.

### Changed

- `users_per_group(name)` no longer makes a separate `?name=` lookup before fetching the
  expanded group listing — one fewer request per call, same results and same error for an
  unknown name. `get_groups(name=...)` sends the name as a URL-encoded query parameter.

### For downstream tool generators

- **Methods renamed:** none.
- **New methods:** `DataModel.get_perspectives`, `DataModel.create_perspective`, `DataModel.delete_perspective`,
  `DataModel.analyze_perspective_requirements`; `Dashboard.get_dashboards_by_datasource`,
  `Dashboard.duplicate_dashboard`, `Dashboard.replace_datasource`, `Dashboard.delete_dashboard`,
  `Dashboard.validate_dashboard_queries`. New mixin file `datamodel/perspectives.py` (facade `Modules`
  entry `perspectives`).
- **Params that gained a TypedDict contract:** `DataModel.create_perspective(tables=...)` →
  `PerspectiveTableSpec` (required `table`; optional `columns: list[str] | "all"`), exported from
  `pysisense`.
- **Params that gained a `Literal` enum:** none.
- **Additive shape changes (consumers matching exact key sets must widen):** `get_dashboard_columns` rows
  may carry `source: "hierarchy"`; `get_unused_columns_bulk` no longer emits the fabricated
  `Unknown`/`Table` row; error dicts from nested Sisense error bodies now carry the real message and may
  append a validation sub-error.

## [2.0.1] — 2026-08-31

### Fixed

- **`get_user` and `get_users_all` now read group membership from the group side**, the same
  source `users_per_group` and the Sisense UI use. 2.0.0 moved `users_per_group` to that
  source but left the user readers on the user record, which Sisense does not populate with
  its derived groups (`Admins`, `All users in system`) — so the two canonical methods
  disagreed about the same person: `get_user(x)["GROUPS"]` returned `['Everyone']` for a user
  `users_per_group("Admins")` listed as a member.

  `GROUPS` and `GROUP_IDS` now include those derived memberships, so all three methods agree.
  Consumers counting entries in `GROUPS` will see larger lists for affected users. If the
  group fetch fails the fields fall back to the user record rather than coming back empty.

  Reported by the FES Assistant project.

- **Documented the rule for the universal groups**, which the fix above makes visible:
  targeted questions give complete answers, only the all-groups view filters.
  `get_user(email)["GROUPS"]` and `users_per_group("Everyone")` both report every group a
  user is in; `users_per_group()` omits `Everyone` and `All users in system` for readability.
  Do not derive one person's groups from the all-groups view — use `get_user`.

## [2.0.0] — 2026-08-31

**A focused release, not a rewrite.** The major version is here because some changes are
incompatible, not because the SDK was rebuilt — it is the signal that stops `pip install -U`
from upgrading anyone into them unasked. Pinning `pysisense>=1,<2` keeps you on 1.x.

Most code needs no changes: the canonical user row deliberately keeps its 1.x field names
**and meanings** (`ROLE_NAME`, `GROUPS`), and both are joined by new fields rather than
replaced. The upgrade list below is short.

Upgrading? Read the **[upgrade guide](docs/upgrading.md)** — it maps every change
old-to-new and starts with a symptom → cause → fix table.

### What you must change

The user row is **additive** — `ROLE_NAME` and `GROUPS` keep their 1.x names and meanings,
so role comparisons and group reads keep working. What needs action:

1. **`GROUPS` now includes `Everyone`**, which `get_users_all()` used to strip out. The key
   and its meaning are unchanged; only this value was added.
2. **Detect failures with `result.get("ok") is False`**, never by matching an exact key set.
3. **`get_unused_columns_bulk` returns a dict**, not a list — read `result["results"]`.
4. **`get_connections` was removed** — use `get_connections_all`.

### Breaking

- **Canonical user row** — `get_user()` and `get_users_all()` now return one shared shape:
  `USER_ID, USER_NAME, EMAIL, FIRST_NAME, LAST_NAME, IS_ACTIVE, ROLE_ID, ROLE_NAME,
  ROLE_DISPLAY_NAME, ROLE_RAW_NAME, GROUP_IDS, GROUPS`. In 1.x the two methods disagreed
  with each other on both the role vocabulary and the group fields; `ROLE_NAME` and
  `GROUPS` now mean the same thing in both.
- `Everyone` is no longer filtered out of group memberships. The SDK reports what Sisense
  stores; consumers decide what to hide.
- `get_users_all()` returns a plain error dict on failure instead of a list-wrapped
  `[{"error": ...}]`.
- **`users_per_group(group_name=None)`** returns flat membership rows, one per (group, user).
  `None` returns all memberships. Groups with no members contribute no rows, so the row
  count equals the real membership count. Membership is read from the group side
  (`GET /api/v1/groups?expand=users`) — the source the Sisense UI shows — so the
  auto-generated `Admins` and `All users in system` groups report their real members;
  Sisense does not expose those on the user side. `Everyone` and `All users in system` are
  omitted from the all-groups view by default (Sisense fills both with every user, so they
  duplicate `get_users_all`); naming one directly still returns its members. `users_per_group_all()` derived its `Admins` entry from
  users' roles instead of membership.
- **Every failure dict carries `"ok": False`** — the self-identifying, forward-compatible
  failure marker.
- **Failure shapes converged.** `get_data`, `get_dashboard_share`, `get_dashboard_columns`,
  `get_datamodel_shares`, `get_datasecurity` and `get_datasecurity_detail` no longer return
  `[]` on failure; `create_connections` no longer returns `None`; `add_dashboard_shares`,
  `add_dashboard_script` and `add_widget_script` no longer return message strings. An empty
  list from a read method now always means a genuinely empty result.
- Those three write methods also return dicts on **success**:
  `{"success": True, "message": ...}`, with `new_shares` / `updated_shares` counts for
  `add_dashboard_shares`.
- **`get_unused_columns_bulk`** always returns `{"results": [...], "errors": [{"ref", "error"}]}`.
  Total failure adds `"ok": False` and a top-level `"error"`. The `failed_references` key was
  renamed to `errors`.
- **`get_groups(name=...)`** with an unknown name returns an error dict naming it, instead of
  an empty list. The unfiltered call still returns `[]` when the server has no groups.
- **Removed** `get_connections` (deprecated in 1.1.0) — use `get_connections_all`.
- **`get_user_email_and_group_name_maps` is now private** (`_get_user_email_and_group_name_maps`).
  It existed only to serve `get_all_dashboard_shares` and `Dashboard.get_dashboard_share`,
  returning raw ID-to-name lookup maps rather than answering a question anyone asks. Build the
  maps from `get_users_all()` and `get_groups()` if you were using it.

### Deprecated

Still functional, behavior frozen at the 1.x shape, marked with PEP 702 `__deprecated__`:
`get_user_with_role_and_group_names` → `get_user`;
`get_users_with_role_names_and_group_names` → `get_users_all`;
`get_users_expanded` → `get_users_all`; `get_group` → `get_groups`;
`users_per_group_all` → `users_per_group`; `get_unused_columns` → `get_unused_columns_bulk`.

### Added

- `ROLE_DISPLAY_NAME`, `ROLE_RAW_NAME` and `GROUP_IDS` on every canonical user row.
  `ROLE_NAME` and `GROUPS` keep their 1.x meanings (the UI role name and the group names);
  `ROLE_DISPLAY_NAME` restates `ROLE_NAME` unambiguously and `ROLE_RAW_NAME` carries the
  raw Sisense role value.
- `get_groups(name=...)` — exact-match server-side group lookup.
- **`create_user` / `update_user` accept both role vocabularies** — raw (`super`), UI
  (`sysAdmin`), or a human phrasing (`sys admin`, `System Administrator`), matched ignoring
  case, spaces and punctuation. Previously `sysAdmin` and `dashboardDesigner` were rejected,
  so a role read from a user could not be written back. Roles the instance defines itself
  (`dataDesigner`, `dataAdmin`, `admin`, `custom_*`) always win over an alias, so `admin`
  never resolves to `super` and `data designer` never resolves to `contributor`. An
  unmatched name now reports the roles the instance actually has.
- **`add_datamodel_shares` supports EXTRACT models** — the "Fixing Bug… will be fixed in V2"
  error is retired. Returns `{"success": True, "message", "new_shares", "updated_shares",
  "skipped"}`, where `skipped` names every requested share that was not submitted.
- `raw_body` on failure dicts: when a server error body cannot be recognised, `error` stays a
  clean sentence and the redacted, truncated dump travels in `raw_body`.

### Fixed

- Shares for **inactive users** are no longer submitted to Sisense, which accepts them
  (HTTP 200) and then silently drops them — they are reported in `skipped` instead.
- Both EXTRACT and LIVE data model permissions are written with the `partyId` key
  (live-verified; a `party`-keyed entry is silently discarded).
- `add_datamodel_shares` fails loudly when none of the requested shares resolve, instead of
  writing the existing shares back unchanged and reporting success.
- Datasecurity readers return `[]` for a rule-less model instead of a fabricated blank row,
  so row counts always equal real rule counts.
- `get_all_dashboard_shares` no longer emits placeholder rows for unshared dashboards.
- `WellCheck`'s class docstring no longer claims unused-column analysis, which lives on
  `AccessManagement`.

---

Releases before 2.0.0 are not recorded here; see the
[commit history](https://github.com/sisense/pysisense/commits/main) and
[GitHub releases](https://github.com/sisense/pysisense/releases).
