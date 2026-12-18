# Architecture

## Purpose and Lookup Order

This document maps domains, their business submodules, dependencies, runtime entry points, and physical code locations. Project purpose and business constraints are owned by [CONTEXT.md](CONTEXT.md); document ownership and artifact lifecycle are owned by [CONTEXT.md](CONTEXT.md#maintenance-and-document-ownership).

Locate code in this order: **business question -> domain -> business submodule -> file/symbol -> consumers and tests**. Use [references/index.md](references/index.md) for algorithms, SQL contracts, product exceptions, and detailed designs. Do not maintain a program-by-program catalog here.

## Domain Submodule Architecture

This overview groups the current source by **domain -> business submodule**. Repeated occurrences of the same submodule are combined into one capability; technical directories such as `ports` and `repositories` are excluded from the business inventory. The tree is a logical ownership map, not a proposed filesystem move.

### Current Business Submodules

```text
src
|-- inline_domain
|   |-- aoi_rs
|   |-- aoi_tt
|   |-- ctq
|   |-- spc
|   |-- monitor
|   `-- shared
|-- indicator_domain
|   |-- qtime
|   |-- ijp
|   |-- ijp_hole
|   |-- point_test
|   `-- shared
|-- iqc_domain
|   |-- eva_materials
|   |-- lifetime
|   `-- trace
|-- alert_domain
|   |-- matrix
|   |-- history
|   |-- capability
|   `-- shared
|-- quality_trace_domain
|   |-- concentration
|   `-- history
|-- yield_domain
|   |-- mapping
|   |-- mwd_trend
|   `-- sheet_lot
|-- equipment_domain
|   `-- (no named business submodule packages)
`-- shared_kernel                  cross-domain support, not a business domain
```

Business policy follows these same owners under `config/domain/<domain>/<submodule>.yaml`.
The corresponding domain entry lists its `submodules`. Cross-module settings use `shared.yaml`;
Yield assembles the selected product's `product_overrides` from these files. The Inline entry
also holds `monitor.scrap_factory_mapping`. Equipment keeps its domain-level policy, and the
independent API notification job reads `config/domain/api/notification.yaml`.

### Submodule Responsibilities and Collaboration

| Domain | Submodule | Business responsibility and relationship |
|---|---|---|
| `inline_domain` | `aoi_rs` | AOI RS defect counts/density, Sheet/Lot and month/week/day reports, weekly product-column PPT summaries, and RS-specific decoration; owns independent RS facts while reusing domain-shared throughput and decision capabilities. Weekly summaries consume the current chart projection, keep a fixed previous ISO week, and retain throughput/specification metadata even when no RS defects are recorded |
| `inline_domain` | `aoi_tt` | AOI TT reports, Sheet/Lot and period statistics, weekly product-column PPT summaries, TT decoration and Particle Size breakdown; reuses shared measurement and decoration capabilities; owns TT/particle trend aggregation and reuses the domain-shared density trend detector. Weekly summaries use TT detection counts and keep Total and particle subsets separate |
| `inline_domain` | `ctq` | Critical-to-quality measurement reports, indicator selection and chart-type rules; reuses the shared measurement/feature/decoration pipeline |
| `inline_domain` | `spc` | Statistical process control, measurement features, CPK/CPM calculation and capability decoration; owns SPC point decoration order (traditional OOS clipping, then the time-scoped central specification band) in `core/spc`, reusing public shared clipping and decision helpers. Isolates ended-week point populations before Sheet/capability aggregation. Automatically reconciles matched previous-week capability records and appends new anomalies through the native workbook writer; explicit administrator uploads remain a separate user-authorized operation. SPC page alerts and monitoring share the configured capability workbook readers and normalized alert selection, while calculations remain the source for ordinary SPC charts |
| `inline_domain` | `monitor` | Inline analysis, alarm and capability ledger readers, local release decisions, published Inline projections, AOI trend histories, AOI_RS period density and replay of final SPC points for weekly project inputs |
| `alert_domain` | `matrix` | The [automatic warning matrix](references/domain/alert_domain/matrix/architecture-alert-dashboard.md), its 14 row definitions, per-product generations and daily snapshot publication |
| `alert_domain` | `history` | [Abnormal-sheet counts and rates](references/domain/alert_domain/history/rules-abnormal-sheet-history.md), OOS/OOC selections, current-week contribution replacement and aggregate workbook storage |
| `alert_domain` | `capability` | [CPK/CPM summary workbooks](references/domain/alert_domain/capability/rules-cpk-summary-workbook.md), project identities, weekly updates, monthly deduplication, annual totals and offline repair |
| `alert_domain` | `shared` | [Published selection and public event projection](references/domain/alert_domain/shared/overview-alert.md), native display results and channel scope. The input adapters live under `infrastructure/adapters/` |
| `inline_domain` | `shared` | Domain-local measurement preparation and snapshots, parameter/specification metadata, OOS/OOC decisions and decoration, throughput/history, process tracing and shared date filtering; supports multiple Inline report modules |
| `indicator_domain` | `qtime` | Q-Time monitoring with two internal use cases: station/Lot waiting time and evaporation-chamber residence time; each has its own source and calculation flow |
| `indicator_domain` | `ijp` | IJP border-overflow analysis, Glass ratios, printer summaries and period summaries; owns shared previous-week IJP alert rules, the application-owned snapshot store port and its atomic Excel adapter for border/hole results |
| `indicator_domain` | `ijp_hole` | IJP large-hole analysis with two-month/three-week count-weighted ratios and Core decoration; reuses `ijp` query/filter contracts, calendar periods and previous-week alert/snapshot contracts while retaining independent counting rules |
| `indicator_domain` | `point_test` | Read-only dense-point workbook report, product-paired detail and corrected-only position summaries; Application consumes a workbook port, Core validates the three-stage block layout and returns the corrected projection without stage fields, Infrastructure reads standard/enterprise-protected inputs through an isolated temporary copy. Presentation lives under Inline指标, draws independent detail boxes per product/step/parameter expander with Sheet ID boxes using the shared SPC trace component, renders image URLs as native links, and caches native payloads by configured path and file generation; no database or live date policies |
| `indicator_domain` | `shared` | Infrastructure display-date exclusions shared by Q-Time station/chamber and IJP border/hole adapters; filters output copies and binds source-time SQL exclusions before aggregation |
| `iqc_domain` | `eva_materials` | Evaporation incoming-material measurements, specifications, per-point decisions and overall material results; product eligibility uses material/cycle/product-request membership, including unwarehoused work orders, without multiplying inspection facts. Owns automatic previous-week IQC/COA NG selection, an application-owned alert store port and its atomic Excel snapshot adapter |
| `iqc_domain` | `lifetime` | Lifetime-test measurement validation, group-local anonymous sample numbering, product/batch filtering and report projection; uses an independent M3 data source |
| `iqc_domain` | `trace` | Verified offline Glass and material evidence, read-only joins with the public lifetime and material ledgers |
| `quality_trace_domain` | `history` | [Quality trace framework](references/domain/quality_trace_domain/history/overview-quality-trace.md) covering typed ID matching, event evidence, coverage and counts. The application coordinates published Inline, Indicator and IQC queries. Optional Lot expansion uses the Yield composition entry to read observed Sheet membership from the active Panel snapshot before history matching. Offline IQC inspection uses the history batch resolver to publish Glass links to the IQC trace index. Inline owns policy-bound SPC week membership and formal and replay AOI day membership |
| `quality_trace_domain` | `concentration` | [Selection analysis](references/domain/quality_trace_domain/concentration/architecture-concentration.md) projects final Inline and Q-Time report facts during inspection. The application reads indexed selections and Core compares volume and quality. The composition root supplies the SPC capability formulas and public visibility policy |
| `yield_domain` | `mapping` | Panel coordinates, mapping layouts, defect distribution, hotspot modification and monthly scaling policies |
| `yield_domain` | `mwd_trend` | Month/week/day defect-rate trends, Code/Group aggregation, daily generation, maintained monthly targets and weighted half-year/quarter/month history |
| `yield_domain` | `sheet_lot` | Sheet/Lot defect rates, allocation, aggregation, capping, simulation and rate overrides |
| `equipment_domain` | No named package split | One integrated critical-parts reporting capability: part identity, baseline/source matching, usage/lifetime progress, warning/decoration, automatic over-limit alerts with an application-owned store port and atomic Excel snapshot adapter, and a dedicated CVD rule branch; these are file-level responsibilities, not existing `parts/` or `cvd/` submodule packages |

### Capabilities Outside Named Submodule Packages

Yield also keeps common Panel-data loading, defect processing, batch statistics, anomaly/alert handling, modifier persistence and exports outside its three named business packages. The three submodules use these common inputs and report coordination; `repositories` is a data-access grouping rather than another business capability.

Yield `mwd_trend` owns the annual period board. The application owns monthly Source/Store protocols. Composition injects bounded database and maintained-workbook readers plus an atomic Excel history store. Pure core functions project weighted half-year, quarter and month rates. The Streamlit section filters public projections and exports one sheet per product. Code filters apply only to detail rows. See [period history rules](references/domain/alert_domain/history/rules-period-trend-history.md).

Inline limit alerts use [limit_alerts.py](src/inline_domain/core/shared/limit_alerts.py) and [limit_alert_query.py](src/inline_domain/application/monitor/limit_alert_query.py) to select released OOS and OOC rows. SPC/CTQ share Sheet calculations. AOI_TT and AOI_RS identify Sheet or Lot by `chart_kind` and `point_id`. The [TT alert points](src/inline_domain/core/aoi_tt/alert_points.py) use raw Total measurements and the By Lot mean per tested Sheet. The [ledger adapter](src/inline_domain/infrastructure/shared/alert_ledger_repository.py) accepts each module's keys. [AOI reconciliation](src/inline_domain/core/shared/aoi_ledger.py) preserves decisions on product detail rows and tracks which rows are current. [AOI refresh receipts](src/inline_domain/infrastructure/shared/aoi_refresh.py) keep inspection metadata beside each workbook. [Ledger names](src/inline_domain/core/shared/alert_ledger_names.py) map each scope to separate `<scope>_oos_decoration` and `<scope>_ooc_decoration` entries in [global.yaml](config/global.yaml). See [Inline alert and decoration rules](references/domain/inline_domain/shared/rules-inline-alert-decoration.md).

Yield's shared alert application coordinates original report calculations and independently publishes Lot/trend result workbooks through an application-owned store port. Infrastructure owns parsed-workbook caching and atomic publication; composition binds configured resource paths. The matrix consumes the public saved-result contract without triggering report analysis, while lazy detail charts retain their report-service path. Inline OOS matrix consumers likewise reuse the existing workbook-level reader. See [published alert result rules](references/domain/yield_domain/shared/rules-yield-alert-results.md) and [ADR-0035](docs/ADR/0035-published-alert-results-for-matrix.md).

Yield's report application retains bounded native caches and adds request-local reuse plus source-health generation validation; display indicator revisions remain distinct from the shared product input revision. ConfigLoader hydrates the domain-owned opt-in Array-time query switch, currently disabled, into runtime processing configuration. The page publishes alerts and renders Group trends before its presentation-owned lazy detail loader requests full Sheet/Mapping results. Automatic and manual Code sections use tracked native expanders/fragments, shared native Lot/matrix projections and bounded session-only figure payloads. Source-generation changes request a coherent full-page reload rather than mixing captured and newly loaded inputs. Cache/version, workbook and lazy-loading contracts belong to [Yield report data flow](references/domain/yield_domain/shared/data-flow-yield-report.md).

IQC retains example-report loading/filtering outside `eva_materials` and `lifetime`. These examples are not a third production business submodule. Inline's `ports` directory groups shared measurement contracts and is not a seventh business submodule. Domain composition/configuration files support module assembly and are likewise excluded from the inventory.

`shared_kernel` is the separate cross-domain support package for configuration, source/display-time policies, cutoff handling, data health, cache/path/snapshot contracts, database connectivity and Excel/CSV utilities. Inline's `shared` belongs to Inline; it is not interchangeable with `shared_kernel`.

The root `api/` package groups the `anomaly`, `yield_trace`, `quality_trace`, `inspection` and `notification` subdomains.
`api/quality_trace/concentration.py` registers the authenticated concentration query for explicit Sheets or warehouse Lots. Both quality trace services use `src/quality_trace_domain/application/lot_sheets.py` to resolve product-specific Sheet membership through Yield. The [portable concentration Skill](skills/trace-concentration/SKILL.md) renders the aggregate response as offline HTML with embedded SVG. In Yield mode it also retains the authorized alert, Lot and Sheet selections from the separate Yield response for reporting and offline redraw.
`api/quality_trace/` registers the [ID and trend history query](references/domain/api/quality_trace/interaction-quality-trace.md) on the existing authenticated host. It authenticates the API key and applies business filters across enabled products, factories and modules before dispatching per-product reads. The Streamlit page and the portable Skill call it over HTTP. Only the optional Skill input adapter calls the Yield endpoint. It retains upstream references locally.
`api/anomaly/` owns the authenticated published-anomaly HTTP adapter, Windows host, deployment scripts and station dictionary maintenance command.
`api/yield_trace/` registers the [Yield trace endpoint](references/domain/api/yield_trace/interaction-yield-trace-api.md) on that host. Its service joins public Lot and weekly trend alerts with the Sheet index produced by inspection or explicit offline backfill. Yield owns weekly Lot membership and Sheet selection in `core/sheet_lot/trace.py` and index assembly in `application/sheet_lot/trace_index.py`.

The project-local [ID history skill](skills/trace-id-history/SKILL.md) queries ID and trend history for manually supplied IDs or optional Yield selections. Its CLI and desktop tester share the same read-only query, public visibility checks and [standalone HTML report renderer](skills/trace-id-history/scripts/report.py). The [behavior tests](tests/unit/tools/test_trace_id_history.py) exercise the join contract. The [portable tests](tests/unit/tools/test_portable_quality_trace.py) verify that all export paths deliver the same report.
`api/notification/core.py` owns pure routing
and public projections, `application.py` owns query/delivery orchestration,
`infrastructure.py` binds the portable HTTP client and SMTP/MIME adapters,
`settings.py` owns validated configuration/credential inputs, and `__main__.py`
composes a one-shot scheduled job. It does not add HTTP endpoints or change the
server lifecycle. See [notification rules](references/domain/api/notification/rules-alert-notification.md).

### Submodule Boundaries and Lookup

Select a domain and named business submodule from this overview first, then use the path grammar below to find its actual implementation. Keep the same stable capability name wherever its implementation is present; add a submodule for a distinct business responsibility, and keep domain-local reuse in that domain's `shared` area. The overview records existing packages and explicitly marks ungrouped capabilities; it does not require creating empty or hypothetical packages.

Within `qtime`, station monitoring uses [the documented decoration workflow](references/design/indicator_domain/qtime/algorithm-qtime-data-decoration.md); chamber monitoring uses [independent database interval rules](references/domain/indicator_domain/qtime/rules-chamber-database.md). Its adapter reads bounded chamber events and resolves the LL1 product specification through MES master data. Chamber monitoring has no workbook source or month-specific source selection. Its application service applies configurable daily point decoration through Core after infrastructure date policies and enabled-product matching, before presentation filters. Sharing a submodule or page does not imply sharing an algorithm.

## Shared Path Grammar

Use the Domain Submodule Architecture as the sole maintained capability inventory across these trees:

```text
src/<domain>/<layer>/<submodule>/
app/{sections,charts}/<domain>/[<submodule>/]
docs/dev_docs/{dev_spec,generated}/<domain>/<submodule>/
docs/project_files/<domain>/<submodule>/
references/{domain,design}/<domain>/<submodule>/
resources/<domain>/<submodule>/
data/<domain>/<lifecycle-group>/
```

### Three-Level Layout

Source code retains its implemented `application`, `core` and `infrastructure` ownership boundaries. Match a business submodule name across its implemented locations; keep existing ungrouped code and shared contracts where they are owned. Presentation and artifacts follow domain/submodule ownership without inserting source-code layer names. Create only directories that contain a real responsibility.

Shared/domain-wide artifacts use `<domain>/shared/`; project-wide material uses `shared_kernel/shared/`. Equipment artifacts use `equipment_domain/parts/` for its integrated parts capability even though the source remains ungrouped. IQC example inputs use `iqc_domain/shared/demo/`. Optional technical archive folders may follow the submodule, while filenames retain their existing naming contracts.

Data already uses lifecycle groups: Inline `aoi_rs`, `aoi_tt`, `ctq`, `spc`, `shared`; Indicator `qtime`; Equipment `parts`; Yield `yield` for common Panel source facts. These existing groups are retained, not relabeled to match every report submodule. Source snapshots and maintained history follow their owning lifecycle.

### Responsibility Map

The [Domain Submodule Architecture](#domain-submodule-architecture) owns the capability inventory and relationships. Select a capability there, then search its scoped paths above. `shared_kernel` supplies cross-domain configuration, time, health, cache/path/snapshot contracts, database connectivity and Excel/CSV helpers; domain-local shared work remains with its domain.

## Source and Test Naming

Choose the domain, layer and business submodule from the [inventory](#current-business-submodules) before naming a file. The package identifies the subject. The filename describes the role within that subject. This extends the local naming convention in [ADR-0021](docs/ADR/0021-indicator-domain-peer-submodules.md).

| Responsibility inside a named submodule | Filename | Example |
|---|---|---|
| Main report or query orchestration | `service.py` | [SPC report](src/inline_domain/application/spc/service.py), [alert matrix](src/alert_domain/application/matrix/service.py) |
| Primary data adapter | `repository.py` | [AOI RS](src/inline_domain/infrastructure/aoi_rs/repository.py) |
| Pure calculations or a report projection | `calculator.py` or `report.py` | [SPC calculations](src/inline_domain/core/spc/calculator.py), [IQC lifetime report](src/iqc_domain/core/lifetime/report.py) |
| Yield transformation pipeline | `processor.py` | [Sheet/Lot](src/yield_domain/core/sheet_lot/processor.py), [month/week/day trend](src/yield_domain/core/mwd_trend/processor.py) |
| A separate use case, rule, or stored artifact | Name its specific responsibility | [IQC alert publication](src/iqc_domain/application/eva_materials/alert_publication.py), [SPC point decoration](src/inline_domain/core/spc/point_decoration.py), [daily matrix snapshot](src/alert_domain/infrastructure/matrix/snapshot.py) |

- Use lower snake case for Python modules and packages, including acronyms such as `aoi_tt` and `iqc_domain`. Keep Python entry names such as `__init__.py`. In a business package, omit the repeated submodule or domain/submodule prefix. Keep distinct names for additional adapters, use cases and artifacts that share the package.
- Keep subject names in flat layers and in shared or technical packages such as `shared`, `ports`, `adapters` and `repositories`. For example, [Yield report orchestration](src/yield_domain/application/yield_service.py) and [Yield alert calculation](src/yield_domain/application/alert_service.py) share a layer. Keep `composition.py` at its domain root.
- Use descriptive PascalCase classes and verb-led snake_case functions. Preserve established public names such as `SpcReportService` and `build_current_cpk_detail`. Inline assembles [current CPK inputs](src/inline_domain/application/monitor/current_cpk_inputs.py) and calculates [current detail](src/inline_domain/core/monitor/current_cpk_detail.py). Alert owns the separate monitoring and summary workflows.
- Use `from src.<domain>...` for absolute imports, including runtime import strings and test patch targets. Package-relative imports are valid within a package. A bare domain import can load a second copy of its classes and caches. Resolve local name collisions with explicit imports or aliases, for example `from src.inline_domain.application.spc import service as spc_service`.
- Give new tests a searchable subject and behavior, for example `test_<subject>_<behavior>.py`. Keep existing scenario names and test locations when a source file moves. Update the callers, patch targets, source inspections and live documentation links in the same change. A Python rename leaves configuration keys, resource filenames, workbook columns and external data contracts intact.

Run [the naming checks](tests/architecture/test_source_naming.py) with `python -m pytest -q tests/architecture/test_source_naming.py`. They check module spelling, redundant prefixes, report entry locations and runtime import roots. Review the choice of business responsibility and exercise consumers separately.

## Dependency Direction and Composition

[Alert composition](src/alert_domain/composition.py) supplies published readers, cache policies and history stores to independent application use cases. The core and application layers depend only on this domain and the shared kernel. Other business domains remain responsible for producing their facts. Inline owns the AOI trend histories, normalized alarm records, SPC capability decisions and weekly point inputs. Indicator owns Q-Time publications. Yield owns its cache and publication inputs in [publication_inputs.py](src/yield_domain/infrastructure/publication_inputs.py). Product and indicator revisions live in [shared infrastructure](src/shared_kernel/infrastructure/indicator_cache.py).

[Alert input caches](src/shared_kernel/infrastructure/alert_input_cache.py) retain parsed Inline, Q-Time and Yield workbook versions and SPC weekly inputs within a process. Readers return isolated copies. The global refresh clears these inputs while a scoped refresh uses its existing file or product key. Streamlit caches presentation data in the app. The API keeps its separate bounded, read-only workbook reader. Scheduled matrix and historical service composition do not import Streamlit or Plotly.

Report pages and the matrix use [the Streamlit selection cache](app/sections/shared/alert_results.py) over [PublishedAlertQuery](src/alert_domain/application/shared/query.py). A missing publication or a cache miss never triggers raw analysis. The page loads optional charts separately from saved alerts. See the [display contract](references/design/shared_kernel/architecture-published-alert-display.md) and [ADR-0051](docs/ADR/0051-alert-domain.md), which updates the assembly location in [ADR-0036](docs/ADR/0036-shared-published-alert-display.md).

The authenticated anomaly HTTP adapter is an independent presentation/composition root under `api/anomaly/`. It authorizes and expands requests, delegates to the [read-only event query](src/alert_domain/application/shared/public_events.py), validates public records and owns pagination. No Streamlit session or producer invocation is required. Inline `monitor` owns the common OOS/OOC selection service and a thin maintained-capability query: the latter reuses normalized CPK/CPM rules, only selects complete ended ISO weeks, and never calls summary maintenance. Inspection uses these application queries to publish retained Inline alert rows under `data/inline_domain/monitor/published_alerts/`. HTTP projects these rows with current release controls and uses native published results for Yield and Q-Time. `shared_kernel` owns pure public-visibility projection, bounded process-local workbook caching and the station-description resource adapter. Yield composition injects the Yield shared Defect Group/factory mapping into its Lot publication flow; pure Lot calculations receive the mapping as an argument. Yield HTTP records consume the published factory and return null station/layer without station metadata or manual attribution. API orchestration does not turn Inline into the owner of other domains' publication protocols. The [API caller guide](references/domain/api/anomaly/interaction-sheet-anomaly-api-client.md) owns the public contract; the [deployment guide](references/domain/api/anomaly/interaction-sheet-anomaly-api-deployment.md) owns service setup and maintenance. The [program overview](references/domain/api/anomaly/architecture-sheet-anomaly-api.md) explains the implementation. The API runtime lives in the cross-domain `api/anomaly/` subdomain.

CPK and CPM are explicit SPC events with a `capability` period identity and six additional public fields. Their object IDs are sorted Sheet ID arrays when complete members are available from the prepared By Sheet points, or null when the saved members are unavailable. Inspection and explicit maintenance publish atomic product/week JSON under `data/inline_domain/spc/sheet_membership/`. Scheduled inspection rewrites up to the configured count of recent complete weeks and verifies coverage and policy for the previous complete week. HTTP reads the saved member list by project identity and ISO week. The ordinary SPC page consumes its own report data. HTTP never invokes the report producer. Sheet/Lot JSON has twelve fields and scalar object IDs. PublicEventQuery derives 科室 from the third station character at read time for ordinary and capability records. Unspecified/LOWER boundaries use `spec`; explicit boundary names survive. Capability visibility uses separate matrix policy rows before source access; a missing policy is unavailable and HTTP never initializes it. Public pagination validates both record kinds and binds product/domain/event source identity plus complete member lists; counts and pages remain per project row.

Yield Lot and Q-Time history workbooks keep release flags on anomaly rows after migration. Yield stores history in product sheets, and Q-Time retains factory sheets. Producers preserve stored flags and retain older rows. The readers support the legacy format during the migration rollout. The public projection excludes internal controls. Operator migration and bounded station synchronization remain explicit operations outside HTTP GET.

The diagram shows code dependencies, not a sequential data pipeline. **Core does not depend on Infrastructure.**

```text
app/ -> application/ -> core/
             |
             +-> consumes application-owned outbound ports
                                  ^ implemented by
                            infrastructure/

domain composition -> assembles application services and concrete adapters
```

- Application services coordinate rules and outbound calls. Adapters manage SQL, workbooks, snapshots, and external resources; they may reuse pure Core rules, but Core must not import adapters.
- Inline factory/date exclusions belong to infrastructure output projections after display-time mapping and before deduplication, feature aggregation, decoration and capability calculations. Fresh/cache/fallback/history/workbook outputs share this contract; source snapshots and maintained decisions are preserved. Core retains period-aggregate availability rules. See [Inline date exclusion](references/domain/inline_domain/shared/rules-inline-date-exclusion.md) and [ADR-0034](docs/ADR/0034-inline-date-exclusion-infrastructure-boundary.md).
- Indicator date exclusions belong to infrastructure after display-time mapping and before decoration/statistics. IJP SQL adapters translate the excluded display interval back to source time before aggregation and detail limits; Q-Time source snapshots remain complete. See [Indicator date exclusion](references/domain/indicator_domain/shared/rules-indicator-date-exclusion.md).
- Reuse public same-layer shared APIs rather than another business module's private implementation. Cross-domain collaboration uses public application contracts rather than another domain's repository.
- Ports may live in a submodule's `ports.py`, a dedicated protocol file, a shared `ports/` package, or the layer root. Locate them by consumer scope rather than assuming a single naming pattern.
- Controlled default resolvers preserve existing static entry points during migration. Exact legacy import exceptions are recorded in the [dependency guard](tests/architecture/test_backend_dependencies.py); they are not precedents for new outward dependencies. The guard checks static imports, not all dynamic calls or implicit I/O.
- Configuration and database lifecycle belong to existing configuration entry points, composition roots, and shared infrastructure. Pages must not introduce direct SQL, workbook persistence, or independent database instances.

### Presentation and Operational Entry Points

The published Sheet/Lot API boundary, alternatives and operating constraints are recorded in [ADR-0037](docs/ADR/0037-published-anomaly-api.md).

The portable consumer in `tools/fetch_sheet_anomalies.py` uses HTTP only and has a standard-library GUI/CLI. Run `uv run --no-sync python tools/fetch_sheet_anomalies.py` to open its GUI directly; there is no separate query launcher. It can also run on another Python-equipped device without this repository's business files or database configuration. It defaults to one complete response and optionally follows every cursor page, retaining explicit partial-source status. Omitted event selection expands to every supported authorized domain/event combination; the GUI defaults to all events and can select OOS/OOC/CPK/CPM individually. Complete JSON/CSV downloads preserve capability fields and source-completeness metadata. Credentials can be filled from the caller process's API_KEY or legacy VIVO_API_KEY environment variable or entered manually; the client does not load key files, and server authentication remains required. The [caller guide](references/domain/api/anomaly/interaction-sheet-anomaly-api-client.md) owns its usage and local-versus-remote test instructions.

On Windows, [the user-session API host](api/anomaly/anomaly_api_service.py) injects caller authorization digests into the API worker environment, supervises its own process family, and provides a current-user logon shortcut. It is independent of Streamlit and is not a Windows system service. The combined launcher `start_streamlit.bat` calls `start_api.cmd --no-pause` before restarting Streamlit. The shared API entry `start_api.cmd` delegates to `api/anomaly/start_anomaly_api.ps1` and the host's serialized `restart`: validate the deployment first, stop its verified process family, confirm listener release, then start and verify the replacement. Readiness requires the anomaly, Yield trace and quality trace routes. The report can resolve the local HTTP endpoint through the host’s read-only deployment and listener checks. Existing scheduled actions and Startup shortcuts can use the forwarding scripts in `tools/`. New launches use `api/anomaly/`. Deployment operations belong to the [deployment guide](references/domain/api/anomaly/interaction-sheet-anomaly-api-deployment.md) and its dated deployment record.

| Path | Responsibility |
|---|---|
| `app/Home.py`, `app/pages/` | Portal initialization and thin page entry points; follow section calls before descending into a domain |
| `app/pages/不良追溯分析.py`, `app/sections/quality_trace_domain/history/` | Submit-gated ID paste, CSV/XLSX column mapping, validation, authenticated HTTP queries and evidence export. No local workbook fallback or Yield selection |
| `app/pages/集中性分析.py`, `app/sections/quality_trace_domain/concentration/` | Single-module and single-factory Lot or Sheet queries, local chart selection and public group export. Both trace pages share `app/sections/quality_trace_domain/id_entry.py` for paste, file upload and preview |
| `api/anomaly/` | Independent FastAPI factory, authenticated Sheet/Lot projection, optional authorized cross-product/source query planning, finite aggregate read work, explicit partial-source results and global public-result pagination; consumes published results and local maintained metadata, with no source-data or publication fallback |
| `app/static/`, special-document page | Portal navigation owns sidebar/tree labels and links. The ledger/weekly page presents four independently configured document collections in `shared_kernel`. See [portal document interactions](references/design/shared_kernel/interaction-portal-documents.md) |
| `app/sections/<domain>/[<submodule>/]` | Query gates, session state, page sections, and presentation coordination; small domains may omit the submodule directory |
| `app/sections/iqc_domain/eva_materials/` | Evaporation material date and annotated enabled-product query, native Streamlit dataframe and cached public payloads; automatically loads previous-week data for all enabled products through the same cache and publishes the NG snapshot independently of manual query controls. The owning IQC adapter filters membership and projects selected product codes before public projection/cache/export, while evaporation cycles remain internal; complete public results support native sorting, search and CSV export |
| `app/sections/iqc_domain/lifetime/` | Enabled-product scope, linked product/status/batch selectors with results displayed only after an explicit query, anonymous public cache and complete native dataframe details; page-header cache refresh invalidates the registered payload; `app/charts/iqc_domain/` builds efficiency-decay, luminance-decay and JNCD curves in child expanders within each product/batch expander, with two test screens per row for decay metrics and only the W screen for JNCD; Core uses a four-point regression and the measured 400H value for the 1200H forecast. Charts label product/screen specification values and both the report and matrix consume published lifetime alerts. The independent administrator [PDF export](references/domain/iqc_domain/lifetime/rules-lifetime-monitoring.md#pdf-报告导出) reuses the anonymous page data, linked selectors and chart builders. [lifetime_pdf.py](app/charts/iqc_domain/lifetime_pdf.py) assembles batch summaries, chart rows and complete public details |
| `app/charts/<domain>/[<submodule>/]` | Chart adapters; Inline shared charts live in `app/charts/inline_domain/`, without a one-to-one directory for every backend submodule. AOI RS and SPC page rendering and PDF reports share UI-independent figure construction. Their administrator export sections own factory selection (ARRAY by default), application data consumption, and separate generation/download actions. AOI RS also has an independent product multiselect; the SPC page export uses the product submitted in its header. The generated PDF is retained in the session for explicit and repeat downloads. Their shared PDF adapter embeds three charts per indicator row and Chinese fonts, with temporary images cleaned on success and failure. Alert sections are excluded |
| `app/components/` | Cross-page components and filter/refresh coordination. The shared product selector gates the main reports and binds both refresh actions to the submitted product. AOI TT renders its independent PDF export before gating the main report. Q-Time uses one independent PDF section for station and chamber charts. `report_export.py` owns generation status, export scope and the download button for SPC, AOI RS, AOI TT, Q-Time and IQC lifetime PDF exports and for the Yield chart data workbook. Calling fragments supply the file builder and keep ownership of their report filters. |
| `app/sections/inline_domain/spc/spc_console.py` | The administrator console groups the submitted-product PDF, whole ledger downloads and a separate product/time point export. Ledger and point controls work before the header query. `point_download.py` invokes `tools.spc_point_export` in a separate process to isolate database hooks and packages only completed Excel files for download. |
| `app/pages/自动预警看板.py`, `app/sections/alert_domain/matrix/` | Matrix filters, native cell cache, visibility controls and independently loaded charts for selected alerts |
| `app/sections/alert_domain/history/`, `app/sections/alert_domain/capability/`, `app/charts/alert_domain/` | Historical query state, tables, product tabs and charts |
| `app/sections/inline_domain/monitor/` | Inline-specific report interactions, AOI_RS density and source decision maintenance |
| `app/pages/历史预警看板.py` | Independent abnormal-sheet, CPK/CPM pass-rate trends, AOI_RS and all-product Yield query sections, with filter expanders collapsed by default. AOI_RS is constructed and rendered only in the `admin=true` display mode. CPK/CPM use independent workbook histories for all-factory pass/fail stacks and separate monthly and weekly pass-rate lines on both combined and per-product charts. Each fragment owns product and query state. Their offline input, weekly rollup and maintenance boundaries belong to [capability summary rules](references/domain/alert_domain/capability/rules-cpk-summary-workbook.md). The Yield fragment follows AOI_RS. The automatic-warning page retains the indicator matrix. AOI_RS uses bounded no-L1 inputs and a separate atomic product-sheet aggregate history store. See [AOI_RS period monitoring](references/domain/inline_domain/monitor/rules-aoi-rs-period-monitor.md). |
| `tools/` | Refresh, diagnostics, offline analysis, and scheduled entry points; independent offline tools need not become report-domain services |
| `tests/` | Unit, architecture, integration, and browser evidence; both mirrored directories and flat test names exist |

Reusable figure builders, chart options and figure styles belong in `app/charts/`. Domain and submodule adapters reuse shared builders there. Sections own report selection, render payload coordination and Streamlit display.

The `api.inspection` command calls [matrix warmup](api/inspection/matrix_warmup.py) after production. The [publication use case](src/alert_domain/application/matrix/warmup.py) queries current published inputs, reconciles missing display decisions and atomically publishes the daily [JSON snapshot](src/alert_domain/infrastructure/matrix/snapshot.py) under `output/cache/alert_matrix/`. The page checks the reference date, cutoff, TTL and each cell's source and revision before reuse. The former `tools/warm_alert_matrix.py` remains a compatibility entry. There is no independent warmup schedule.

The independent `api.inspection` production job covers all dashboard indicators:
Inline SPC/CTQ/AOI OOS/OOC, SPC CPK/CPM with Sheet membership, AOI TT/RS trends,
Yield Lot/trends, Q-Time, IJP AA/hole, parts and IQC evaporation. It calls each
existing domain application producer with full product/factory scope and verifies
current outputs; display and HTTP consumers remain file-only. The unified entry
is `python -m api.inspection`; migrated per-domain commands live under that package,
while historical `tools` command paths only delegate. Atomic run receipts distinguish
uncomputed/failed generations from genuinely empty results. The scheduled email
entry waits for a complete current-day receipt. See [automatic inspection](references/domain/api/inspection/architecture-automatic-inspection.md).

IJP AA/hole, critical parts and both IQC indicators consume saved Excel results through the [auxiliary adapter](src/alert_domain/infrastructure/adapters/auxiliary.py). Absent files or product sheets follow the no-alert display rule. Unreadable or invalid existing results remain unavailable. Parts apply across the factory because the publication has no product attribution. See [matrix architecture](references/domain/alert_domain/matrix/architecture-alert-dashboard.md).

Configuration, maintained resources, runtime data, and output lifecycle are owned by `CONTEXT.md`. Resolve maintained resource locations from the global resource registry; product sheets do not imply product-named resource directories.

## Task-Directed Code Lookup

1. Select the domain and business submodule from the Domain Submodule Architecture. Start a cross-indicator task at the presentation aggregator, then trace each contributing domain.
2. Select the layer and use the [naming guide](#source-and-test-naming) to locate the role. Look for calculations and invariants in Core, use cases and cache contracts in Application, SQL and file adapters in Infrastructure, dependency choices in Composition, and presentation in `app/`.
3. When the project CodeGraph is available, use it first to find symbols, callers, call paths, and likely impact. Check for pending sync after recent edits and confirm key results in the current source. For broad edits, corroborate the graph with scoped ast-grep CLI matches when available. When the graph is unavailable or stale, list the scoped directory with `rg --files` and use `rg -n` to find definitions and references.
4. Trace one use case through its entry point, consumer port, composition binding, and adapter; enter Core when the rule is relevant. Stop unrelated scanning once inputs, outputs, ownership, consumers, and applicable tests are identified.
5. Consult relevant domain documents/ADRs when business semantics or established boundaries matter. Verify stale paths against actual code; no mirrored test directory does not mean no tests exist.

Examples from the repository root when CodeGraph is absent:

```powershell
# Q-Time query and health propagation
rg --files src/indicator_domain/application/qtime src/indicator_domain/infrastructure/qtime
rg -n 'data_health|QTimeDataPort' src/indicator_domain app/sections/indicator_domain/qtime

# Yield month/week/day algorithms
rg --files src/yield_domain/core/mwd_trend

# Shared Inline measurement and its composition binding
rg --files src/inline_domain/infrastructure/shared -g '*measurement*'
rg -n 'measurement|snapshot' src/inline_domain/composition.py

# Search both flat tests and nested test directories
rg --files tests -g '*qtime*' -g '*yield*' -g '*dependencies*'
rg -n 'QTimeReportService|data_health' tests/unit tests/integration tests/architecture
```


## Extension Rules

AOI RS and TT weekly PowerPoint exports follow the existing presentation adapter boundary: each application builds per-factory product-column rows using its own measurement/throughput semantics and a shared weekly table model. A shared `app/charts/inline_domain/` adapter writes editable tables and preserves the configured template master, with up to eight products on each page. Their ordinary-mode presentation sections own independent product/factory/Array-station selections and generation/download actions; TT also owns particle-size selection. Each retains its last complete report in session state. The template reader in `src/shared_kernel/infrastructure/ppt_template.py` normalizes enterprise-protected files through local PowerPoint, captures Open XML bytes before Office closes, cleans temporary copies, and preserves existing user Office sessions. Standard PPTX templates bypass Office. The shared Inline presentation cache retains native template bytes by path/mtime/size. Template paths belong to the global resource registry; detailed rules are in [AOI RS weekly reports](references/domain/inline_domain/aoi_rs/rules-aoi-rs-weekly-report.md) and [AOI TT weekly reports](references/domain/inline_domain/aoi_tt/rules-aoi-tt-weekly-report.md).

The Yield weekly PowerPoint application selects released alerts for the previous completed ISO week from the existing workbook store. The Yield export section composes that selection with the dashboard Group trend figures, a configured template, and the PowerPoint renderer in `app/charts/yield_domain/`. It provides the dashboard download fragment and the generation function used by `tools/generate_yield_weekly_report.py`. The shared slide adapter preserves the template master for both Yield and Inline exports. See [Yield weekly report rules](references/domain/yield_domain/shared/rules-yield-weekly-report.md).

Add files to existing responsibility modules first. Create a submodule when a stable capability or reuse boundary warrants it; no empty symmetry or additional framework is required. Update this map when domains/submodules or ownership change. Keep per-program details and algorithms in code-adjacent or routed subject documents. Proposed structures must not be presented as existing implementation.

AOI RS and AOI TT trend warnings share the pure detector in `inline_domain/core/shared/density_trend_alerts.py` and the compact presentation center in `app/sections/inline_domain/shared/trend_alert_center.py`. Each submodule owns its indicator keys, current report density aggregation, denominator, and exact alert-chart filtering. TT retains measurement-sheet denominators and evaluates Total only, while alert charts retain the indicator's particle breakdown; RS retains throughput denominators and RS-specific decoration. Application services cache the evaluation DataFrame in native payloads. [Daily history rules](src/inline_domain/core/shared/density_trend_ledger.py) reconcile previously triggered keys. [TrendAlertResults](src/inline_domain/application/monitor/trend_alert_results.py) publishes and selects the current day through [TrendAlertWorkbook](src/inline_domain/infrastructure/monitor/trend_alert_workbook.py), which also handles inline flag maintenance and legacy migration. See [TT trend warnings](references/domain/inline_domain/aoi_tt/rules-aoi-tt-trend-alerts.md).
