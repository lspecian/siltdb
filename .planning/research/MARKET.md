# Market and Audience Research: siltdb

**Researched:** 2026-12-13
**Mode:** Ecosystem + comparison (audience selection)
**Overall confidence:** MEDIUM. Competitor events are well sourced; audience sizing and willingness to pay are inferred, not measured. Items marked (training) come from prior knowledge, not 2026 sources, and are LOW.

## 1. Summary and recommendation

**Recommendation: the first beachhead is (b'), a narrowed version of audience (b): developers and small data teams who want fast analytical SQL over Parquet/Iceberg in object storage, behind a Postgres connection string, from one self-hosted binary.** Concretely: "the analytical engine you point at your lake and query with psql, Grafana, Metabase and your app's Postgres driver." Audience (d), the owner's own workloads, is not a market but is the right dogfooding and credibility engine and should run in parallel from day one. Audience (a), the self-hosted warehouse for BI teams, is the expansion step after that. Audience (c), a managed service, comes last.

Why, in short:

- The three segments where siltdb's differentiators (Postgres wire, single binary, open formats, DataFusion) actually matter overlap in one place: "I have Parquet/Iceberg on S3 and want to query it from tools that already speak Postgres, without running a cluster." No incumbent owns this exact niche cleanly. ClickHouse exposes a Postgres port but it is off by default, plain-text-password only, rejects COPY over the extended protocol, and is not offered on ClickHouse Cloud (ClickHouse docs, MEDIUM). DuckDB is in-process and has no first-class server story. Redpanda SQL (ex-Oxla) speaks Postgres wire but is a closed, C++, streaming-centric BYOC product.
- siltdb cannot win on raw speed. Its own benchmark shows ~1.0-1.2x ClickHouse's total and ~1.4x (Parquet) to ~2.6-2.9x (native) DuckDB's. The wedge must be operability and compatibility, with speed as "good enough, near ClickHouse, reproducible", not "fastest".
- Distributed execution is not needed to win the beachhead. Evidence (AWS says median scan ~100 MB; 95% of queries under 300 GB, Futurum, LOW-MEDIUM; the whole DuckDB wave) says single-node covers the first adopters. Distribution should be a later phase, not a v1 gate for adoption. This conflicts with the 2026-12-13 owner decision "v1 includes distributed execution"; section 6 flags it.
- The strategic window is narrowing. 2025-2026 consolidation: Redpanda bought Oxla (Oct 2025), Snowflake bought Crunchy Data (Jun 2025, ~$250M, pg_lake), Databricks bought Neon and Mooncake (2025), SAP bought Dremio (closed Jul 2026), AWS bought DuckLabs (Aug 2026) and is rebuilding Athena on DuckDB, ClickHouse raised $400M at $15B (Jan 2026) and bought Xata, EDB bought Altinity (Nov 2026). Every large vendor is converging on "Postgres front door + lakehouse/Iceberg back end". siltdb's thesis is right but it will be squeezed from above unless it picks a niche the giants ignore: small, self-hosted, open, simple.

**Licensing: stay Apache-2.0** for the engine. Monetise later with a managed service (BYOC first) and optional proprietary add-ons (SSO/RBAC, distributed mode), not a licence change. Rationale in section 7.

## 2. Landscape

| Product | Model | Storage | Interface | Licence | Strengths | Weaknesses (vs siltdb's niche) |
|---|---|---|---|---|---|---|
| ClickHouse (OSS + Cloud) | OSS + managed cloud; $400M Series D at $15B (Jan 2026); >$250M ARR, 4,000+ customers (May 2026, company-stated) | Own MergeTree; also Parquet/Iceberg reads; object-storage-backed in Cloud | Native TCP/HTTP; MySQL and Postgres wire ports (PG port off by default, plain-text password, not on Cloud) | Apache-2.0 | Speed, maturity, ecosystem, replication/sharding, huge community; moving into Postgres (managed Postgres beta, Xata, PeerDB) | Operational complexity, SQL dialect, weak Postgres-wire story, not "just Parquet in place" |
| Redpanda SQL (ex-Oxla) | Vendor-embedded in streaming platform; Oxla acquired Oct 2025, SQL GA May 2026 | Redpanda topics + Iceberg | Postgres wire (no extensions) | Proprietary (C++) | Direct Oxla successor; streaming+Iceberg joins | Tied to Redpanda BYOC; not a standalone OSS product. Oxla as an independent challenger is gone |
| DuckDB / MotherDuck | OSS + managed; MotherDuck ~850 customers, ~$100M raised (conflicting sources, LOW); DuckLabs joined AWS Aug 2026; AWS cites 64M+ downloads/month | Own file, Parquet, Iceberg, DuckLake 1.0 (Apr 2026) | In-process; MotherDuck cloud; Postgres via pg_duckdb | MIT | Fastest single-node (~2x siltdb in own benchmark), huge mindshare, now hyperscaler-backed | Not a multi-user server by design; concurrency and serving need MotherDuck or glue; Postgres wire is third-party |
| StarRocks / CelerData | OSS + enterprise cloud | Own + Iceberg/Hudi/Delta lakehouse | MySQL wire | Apache-2.0 | Strong lakehouse and high-concurrency serving; 4.0 (Oct 2025) adds Iceberg governance, catalog access control | MySQL not Postgres; FE/BE cluster ops; JVM+C++ |
| Apache Doris / VeloDB | OSS (Apache) + VeloDB cloud | Own + lake | MySQL wire | Apache-2.0 | Real-time + search + vector in one; 4.1 released | Same operational weight; MySQL protocol; Chinese-centric community (training, LOW) |
| Databend | OSS + hosted/BYOC | Object storage native | MySQL/HTTP/own | Mixed (Apache-2.0 and ELv2 reported; sources conflict, check LICENSE) | Rust, Snowflake-style cloud warehouse, closest architectural cousin | Small community, no Postgres wire, licence ambiguity |
| Firebolt (Core) | Cloud + free self-hosted Core (Jun 2025) | Object storage, Iceberg, DuckLake | HTTP/own driver | Core: conflicting (originally closed, later "open source preview"; verify) | Single binary to 256 nodes, user-facing latency pitch | Own protocol and SQL dialect; no-compete clause on hosted use |
| Tinybird | Managed SaaS on ClickHouse; developer plans from ~$25-49/mo (conflicting sources, LOW) | ClickHouse | HTTP API endpoints from SQL pipes, JWT row-level policies | Proprietary SaaS (ClickHouse underneath) | Best developer experience for user-facing analytics; Tinybird Local | Proprietary, API-first not SQL-first, vendor lock-in |
| Trino / Starburst | OSS + Starburst Galaxy | Any via connectors (Iceberg first-class) | Trino HTTP/JDBC | Apache-2.0 | Federation, Iceberg maturity, big-cluster scale | JVM, cluster-first, slow on small data (siltdb ~4x faster in own test, single node), heavy ops |
| Dremio | Now part of SAP (closed Jul 2026) | Iceberg + Polaris co-creator | Arrow Flight / JDBC | Mixed | Iceberg V3, Polaris | Enterprise-led, roadmap now SAP's |
| Snowflake / Databricks | Hyperscale SaaS | Proprietary + Iceberg/Delta | Own + Postgres products (Snowflake Postgres, Lakebase) | Proprietary | Ecosystem, governance, all-in-one | Cost, lock-in, cloud-only; irrelevant for the self-host niche |
| pg_duckdb / pg_mooncake / Crunchy Data Warehouse (pg_lake) / ParadeDB | Postgres extensions; Crunchy to Snowflake, Mooncake to Databricks | Parquet/Iceberg in S3 via DuckDB | Postgres itself | pg_duckdb MIT; pg_lake open source (verify); ParadeDB pg_analytics archived Mar 2025 | Real Postgres compatibility, one system for OLTP+OLAP | Analytical speed bounded by Postgres planner/process model; operational coupling to OLTP; two acquired by hyperscalers |
| DataFusion-based newcomers (InfluxDB 3, GreptimeDB, LakeSail, Spice, Cube, Comet, etc.) | Mixed | Parquet/Arrow | Mixed | Mostly Apache-2.0 | Shared engine, fast improvement (DataFusion 55, Aug 2026) | Mostly niche verticals (time series, Spark replacement, AI data); none sells "Postgres-wire OLAP over Parquet" |

Direct-competitor read: the nearest peers are Redpanda SQL (closed, tied to streaming), pg_duckdb/pg_lake (Postgres extensions) and Firebolt Core (own protocol). A standalone Apache-2.0, Postgres-wire, single-binary OLAP server over Parquet/Iceberg is an unoccupied position as of Dec 2026, to the extent search could show (MEDIUM; absence of evidence).

## 3. Trends

1. **Iceberg won the format war; catalogs are still fragmented.** Polaris became an Apache TLP in Feb 2026; Iceberg 1.11 shipped May 2026. A Jan 2026 practitioner survey (author-run, sample size unknown, LOW-MEDIUM): Glue 39%, Nessie 29%, S3 Tables 25%, Polaris and Lakekeeper 21% each. Implication: REST catalog reads (siltdb has) plus Glue and S3 Tables support are table stakes; Iceberg writes are a differentiator because siltdb is currently read-only on Iceberg.
2. **Everyone is bolting a Postgres front door onto analytics.** ClickHouse Managed Postgres (beta May 2026), Snowflake Postgres/pg_lake, Databricks Lakebase, EDB+Altinity, Redpanda SQL. Postgres wire is a validated distribution lever, but it is also now contested by incumbents with sales teams. Being merely "Postgres-compatible" is not a moat.
3. **Small data / single node is mainstream.** AWS acquired DuckLabs and is rebuilding Athena around DuckDB (Aug-Dec 2026); DuckDB 64M+ monthly downloads (AWS-stated); Futurum cites median scan ~100 MB (LOW-MEDIUM). Counter-view (Tinybird): single-process engines lack multi-user serving and SLAs. That gap (a DuckDB-class engine as a proper server) is where siltdb sits.
4. **User-facing/real-time analytics is a ClickHouse-dominated market.** ClickHouse is the default; Pinot for very high concurrency; Druid fading (opinion pieces, LOW). Tail latency (p95/p99) and concurrency, not single-query speed, decide. siltdb has no concurrency or p99 data yet.
5. **Licensing.** The 2021-2024 relicensing wave (Elastic, Redis, HashiCorp, Mongo) produced forks (OpenSearch, Valkey, OpenTofu) and some retreats (Elastic to AGPL). The leading analytics engines siltdb competes with are permissive: ClickHouse Apache-2.0 (and EDB-Altinity says it stays so), StarRocks/Doris Apache-2.0, DuckDB MIT, DataFusion Apache-2.0. A source-available licence would be a handicap against them and against the "open formats, no lock-in" message. Evidence is trade press, MEDIUM.
6. **Consolidation.** Independent analytics startups are being absorbed at a rapid pace (see section 1). Two reads: acquisition is a plausible outcome for a technically strong niche player (the Oxla, Mooncake, Crunchy, DuckLabs pattern), and standalone challengers are scarce, which helps differentiation.
7. **How comparable companies found first users (mostly training knowledge, LOW unless noted).** ClickHouse: Yandex internal production use first, then ClickBench as a credibility artifact. DuckDB: Python/R data scientists, "SQLite for analytics", frictionless pip install. MotherDuck: DuckDB community plus Hacker News. Tinybird: developers via blog content and SQL-to-API. Oxla: benchmark claims versus ClickHouse, then pivoted into an acquisition. DataFusion itself topped ClickBench for Parquet in Nov 2024 (DataFusion project blog, MEDIUM) and says it will focus on broad speed over ClickBench in 55.0 (Aug 2026). Pattern: a reproducible benchmark plus a zero-friction install plus a narrow, clearly stated use case beats breadth.

## 4. Audience analysis

### (a) Data/analytics teams self-hosting a warehouse over Parquet/Iceberg, queried from BI tools

- **Size and willingness to pay:** Large in headcount, but buyers are procurement-driven and risk-averse. Willing to pay for support/SLAs, not for software; incumbents (Trino, Starburst, Dremio, StarRocks, DuckDB+MotherDuck, ClickHouse) are free or well funded. Confidence MEDIUM-LOW (inferred).
- **Day-one needs:** BI tool compatibility (Tableau, Metabase, Superset, Power BI, DBeaver, Grafana), RBAC and row/column security, SSO/LDAP, catalog integration (Glue, Polaris, Unity), Iceberg and Delta, joins and window correctness across the TPC-DS surface, HA, observability, upgrade safety, dbt adapter.
- **Served well already by:** Trino/Starburst (federation), StarRocks (lakehouse), ClickHouse, Snowflake/Databricks, Athena (now DuckDB-powered). The README itself admits BI tools are untested and there are no roles or GRANTs.
- **siltdb wedge:** Postgres wire means no new driver or semantic-layer work; single binary lowers ops cost versus Trino/StarRocks clusters; near-ClickHouse speed on Parquet.
- **v1 implication:** Needs RBAC, catalog breadth, TPC-DS correctness, HA. The heaviest scope list of the four audiences; distributed execution is only needed for the larger end of the segment.
- **Verdict:** Right second target; wrong first one. Winning requires a long checklist before the first happy user.

### (b) Developers embedding analytics in apps via the Postgres wire protocol

- **Size and willingness to pay:** The ClickHouse/Tinybird/Pinot segment is demonstrably real and paying (ClickHouse >$250M ARR; Tinybird's free-to-paid ladder). But the paying core wants managed ingestion, APIs and SLAs. The self-hosted developer slice is large but pays little until it grows. MEDIUM.
- **Day-one needs:** Fast ingest (streams, bulk), real writes with durability, p99 under concurrency, simple deploy (Docker/Helm), drivers that just work (psycopg, pgx, node-postgres, JDBC; siltdb already tested on these), upserts/updates for some cases, per-tenant access control, backups.
- **Served well already by:** ClickHouse (default), Tinybird (DX), Pinot/Druid (high concurrency), Postgres+pg_duckdb/pg_mooncake (small scale).
- **siltdb wedge:** "Your app already speaks Postgres": no ClickHouse client library, no HTTP dialect, no ETL into a second system if data is already Parquet. Lowest friction for the sub-terabyte case where teams currently overuse Postgres or stand up ClickHouse prematurely.
- **v1 implication:** Needs production-grade ingest (own storage/writes), concurrency and p99 numbers, connection limits, auth by default. Does not need distribution initially.
- **Verdict:** Best first beachhead when narrowed to read-heavy analytics over existing Parquet/Iceberg plus bulk loads. Do not market as a ClickHouse/Tinybird replacement for high-rate streaming ingest yet (no WAL, no transactions, whole-generation UPDATE/DELETE).

### (c) Managed/cloud service

- **Size and willingness to pay:** Where the money is (ClickHouse Cloud, MotherDuck, Tinybird, Snowflake all monetise here). But it requires a company, 24x7 ops, multi-tenancy security and a billing system, and competes head-on with funded rivals that now have Postgres offerings. MEDIUM on market, HIGH on cost.
- **Day-one needs:** Everything in (a) and (b), plus isolation, autoscaling, backups, billing, compliance.
- **siltdb wedge:** Weak until the engine has a user base; managed demand follows OSS adoption (ClickHouse, DuckDB, Tinybird all show that order).
- **Verdict:** Later. BYOC or a single-tenant hosted option first, once there are users asking for it.

### (d) The owner's own workloads

- **Size and willingness to pay:** One user, no revenue. But it supplies three things nothing else can: real production telemetry, a credible "we run it ourselves" statement, and a forcing function for correctness and operability.
- **Day-one needs:** Whatever the owner's workloads need (not known to this research; the owner should write down the 3-5 real queries and data shapes).
- **Verdict:** Run in parallel as a design partner, not as the product strategy. A product shaped only by one user's workloads is a risk; use the workloads as a regression and benchmark corpus alongside ClickBench.

## 5. Beachhead recommendation and expansion order

**Beachhead (0-12 months): developers and small data teams querying Parquet/Iceberg in S3/local from Postgres-speaking tools, single-node, self-hosted.**

Positioning statement (draft, test with users): *"siltdb is an open-source analytical SQL server for your Parquet and Iceberg data. One binary, any Postgres client, speed close to ClickHouse, no cluster and no lock-in."*

Why this narrowing works: it is the intersection of the strongest siltdb properties and the weakest incumbent properties, it requires the shortest list of table-stakes features, and it generates the benchmark and integration artifacts that later audiences need.

Expansion order:
1. **Beachhead:** developers/small teams + owner's workloads as design partner. Trigger to proceed: 10+ external users running it on real data weekly (note: no target is derivable from research; this is a proposed gate).
2. **Audience (a), BI/data teams:** after RBAC, BI-tool certification, Iceberg writes and catalog breadth (Glue, Polaris). Trigger: users asking for multi-user access control.
3. **Audience (b) heavy: user-facing, high-ingest, high concurrency:** after own storage engine is production-proven (WAL, merges) and concurrency/p99 benchmarks exist.
4. **Audience (c), managed:** BYOC then hosted, once (1)-(3) produce inbound demand. Distributed execution arrives with this stage or the large-team end of (a), whichever is first.

Alternative considered and rejected: lead with (a). Rejected because of the checklist length and because Trino, StarRocks, Athena-on-DuckDB, and Dremio-under-SAP already cover it with enterprise sales motion. Alternative also rejected: lead with a "ClickHouse killer" narrative. At ~1.0-1.2x ClickHouse and ~2-3x slower than DuckDB, siltdb loses that claim in any public comparison and invites exactly the benchmarks it loses.

## 6. Implications for v1 scope

Must-haves for the beachhead (rank-ordered):
1. **Trustworthy correctness and safety:** correctness suites (TPC-H/TPC-DS/ClickBench answers, sqllogictest), auth by default, connection limits, spilling in custom operators (current CONCERNS), upgrade guarantees. A wrong result is fatal for adoption.
2. **Postgres-compatibility that survives real tools:** certify Grafana, Metabase, Superset, DBeaver, Tableau/Power BI via Postgres driver; pg_catalog completeness; typed arrays; Postgres-style errors. README says BI tools are untested; that is the single largest gap against the stated pitch. Add a dbt adapter (dbt-postgres likely works partially; verify) and a Grafana datasource (training, LOW).
3. **Zero-friction install:** published binary, Docker image, Homebrew/apt, Helm; first query in under 60 seconds against a public Parquet/Iceberg dataset.
4. **Open-format breadth:** Iceberg reads exist; add Glue and S3 Tables catalogs, Delta Lake reads (training: common ask, LOW), Iceberg writes (this is the "own storage and writes" item expressed in the open-format way: writes that other engines can read; a stronger story than a proprietary part format).
5. **Reproducible benchmarks:** ClickBench submission (single-node c6a.4xlarge, so published results are comparable), TPC-H SF100, and the in-house suite on quiet dedicated hardware. Position as "within ~1.2x of ClickHouse on Parquet with one binary", and publish where it loses. The 2026-12-13 Mac comparison was discarded for noise; use dedicated hardware.
6. **Concurrency and p99 data:** a 50-200 concurrent-client benchmark with Postgres drivers, to answer the user-facing question honestly.

Distributed execution: **not required for first adoption in the beachhead.** Evidence: small-data prevalence (AWS-stated numbers, LOW-MEDIUM), the DuckDB ecosystem, and that incumbent single-node success stories exist. It is required for the upper end of (a) and for credible "replace Trino/ClickHouse cluster" claims. Recommendation to the owner: keep distributed in the roadmap but sequence it after production safety, writes and BI compatibility; treat it as a v1.x/v2 milestone, not a gate for the first public release. The 2026-12-13 decision to put it in v1 should be revisited; this is a judgement from market evidence, not a technical assessment (that belongs in ARCHITECTURE research).

Anti-features for now: a proprietary part/storage format with no interoperability, MySQL/ClickHouse wire compatibility, streaming ingest connectors beyond COPY, vector search/full-text (Doris, ParadeDB territory), a custom SQL dialect.

## 7. Licensing and business model

- **Engine: keep Apache-2.0.** Reasons: all major competing engines are permissive (ClickHouse, StarRocks, Doris, DuckDB MIT, DataFusion, Trino); BSL/ELv2 would add legal-review friction and fork risk for a project without market power; the "open formats, no lock-in" message is incompatible with a restrictive licence; Apache-2.0 aligns with DataFusion and keeps acquisition options open (Oxla, Mooncake, DuckLabs outcomes). Cost: a hyperscaler could host it (AWS did this to Elastic, which led to relicensing). Mitigation: the realistic threat to a project of this size is obscurity, not AWS; revisit only if adoption makes cloud resale a real revenue threat, and at that point prefer a time-delayed approach (FSL/BSL with conversion) only for new proprietary components, never retroactively. MEDIUM.
- **Business model (sequence):** (1) free OSS; (2) paid support/consulting for early adopters, which funds the work and surfaces requirements; (3) BYOC/managed service; (4) proprietary add-ons for enterprise (SSO, fine-grained RBAC, distributed coordinator, audit) as a clearly separated "open core" boundary decided up front. This matches ClickHouse/Tinybird/MotherDuck's order (OSS adoption, then cloud).
- **Caution on Firebolt-style "free forever but not OSS" and licence ambiguity (Databend):** ambiguity costs trust; publish a clear licence and contribution policy early.
- Funding reality check: competitors with real revenue and capital (ClickHouse $15B; MotherDuck ~$100M; Dremio ~$405M) mean paid-cloud competition is expensive. A bootstrapped or small-seed path should plan for cheap-to-run segments (self-host plus support) rather than head-on cloud.

## 8. Sources

HIGH/MEDIUM (primary or multiple credible sources):
- ClickHouse $400M Series D, $15B: https://businesswire.com/news/home/20260116008883/en/ClickHouse-Raises-$400M-Series-D-Led-by-Dragoneer-to-Accelerate-Expansion-Across-Analytics-and-AI-Infrastructure ; https://techcrunch.com/2026/01/16/snowflake-databricks-challenger-clickhouse-hits-15b-valuation/
- ClickHouse >$250M ARR, 4,000 customers (company statement, May 2026): https://clickhouse.com/blog/clickhouse-tops-250m-arr-and-4000-customers
- ClickHouse PostgreSQL interface docs: https://clickhouse.com/docs/en/interfaces/postgresql
- Redpanda acquires Oxla: https://www.businesswire.com/news/home/20251028697708/en ; Redpanda SQL GA: https://redpanda.com/blog/redpanda-sql-ga
- EDB acquires Altinity (Nov 2026): https://enterprisedb.com/press-releases/edb-acquires-altinity-bring-together-two-leading-open-source-databases-advancing-its ; https://www.blocksandfiles.com/architecture/2026/11/06/edb-buying-altinity-to-integrate-postgresql-with-clickhouse/5308082
- ClickHouse acquires Xata: https://www.itpro.com/uk/business/acquisition/clickhouse-expands-enterprise-platform-with-xata-acquisition
- Snowflake acquires Crunchy Data: https://snowflake.com/en/news/press-releases/snowflake-acquires-crunchy-data-to-bring-enterprise-ready-postgres-offering-to-the-ai-data-cloud/ ; pg_lake: https://www.snowflake.com/en/blog/engineering/pg-lake-postgres-lakehouse-integration/
- Databricks acquires Mooncake: https://www.databricks.com/blog/mooncake-labs-joins-databricks-accelerate-vision-lakebase
- AWS buys DuckLabs: https://duckdb.org/2026/08/26/ducklabs-to-join-aws ; https://www.theregister.com/databases/2026-08-26/aws-buys-ducklabs-the-people-behind-the-popular-in-process-olap-database/5292590 ; https://aboutamazon.com/news/company-news/aws-ducklabs
- Dremio part of SAP: https://www.dremio.com/newsroom/dremio-deepens-apache-iceberg-leadership-with-v3-support/
- DuckLake 1.0 on MotherDuck: https://motherduck.com/blog/announcing-ducklake-1-0-on-motherduck.md ; DuckDB history: https://www.duckdb.org/history
- Firebolt Core: https://www.firebolt.io/blog/introducing-firebolt-core ; https://github.com/firebolt-db/firebolt-core
- StarRocks 4.0: https://www.starrocks.io/blog/starrocks-4.0-now-available ; Doris 4.0: https://doris.apache.org/releases/v4.0/release-4.0.0/
- DataFusion 55.0.0: https://datafusion.apache.org/blog/2026/08/25/datafusion-55.0.0 ; ClickBench fastest-Parquet post: https://datafusion.apache.org/blog/2024/11/18/datafusion-fastest-single-node-parquet-clickbench/
- Why startups bet on DataFusion: https://thenewstack.io/why-startups-are-betting-everything-on-apache-datafusion/ ; 2025 DataFusion systems: https://www.influxdata.com/blog/datafusion-2025-influxdb/

LOW (single source, blog, or vendor-authored):
- Iceberg catalog survey (author-run): https://datalakehousehub.com/blog/2026-02-state-of-the-apache-iceberg-ecosystem/ ; https://datalakehousehub.com/blog/iceberg-market-2026
- Small-data figures and AWS-DuckDB framing: https://futurumgroup.com/insights/aws-adopts-duckdb-a-rare-moment-of-hyperscaler-humility-for-ai-agents/ ; Tinybird counter-view: https://www.tinybird.co/schema-evolution/small-data-is-fine-until-its-not
- Licensing trends: https://thenewstack.io/forks-clouds-and-the-new-economics-of-open-source-licensing/ ; https://www.youngju.dev/blog/culture/2026-05-14-open-source-licensing-trends-2026-bsl-sspl-elastic-hashicorp-redis-relicensing-rebellion-deep-dive
- Tinybird pricing (third-party trackers, conflicting): https://tinybird.co/pricing ; https://www.withorb.com/pricing-atlas/tinybird
- MotherDuck funding: https://sacra.com/c/motherduck ; ClickHouse ARR estimate: https://sacra.com/c/clickhouse/
- Real-time analytics comparisons (vendor-written): https://www.tinybird.co/blog/md/clickhouse-vs-pinot ; https://clickhouse.com/resources/engineering/best-columnar-databases
- Databend licence: https://www.linuxlinks.com/databend-cloud-data-warehouse/ ; https://github.com/datafuselabs/databend
- ParadeDB pg_analytics archived: https://github.com/paradedb/pg_analytics ; pg_duckdb: https://github.com/duckdb/pg_duckdb

Internal: /Users/lspecian/Development/siltdb/README.md, /Users/lspecian/Development/siltdb/docs/benchmark-comparison.md, /Users/lspecian/Development/siltdb/.planning/PROJECT.md.

## 9. Confidence

| Area | Level | Reason |
|---|---|---|
| Competitor events 2025-2026 (acquisitions, funding, releases) | MEDIUM-HIGH | Multiple press and primary sources; ARR/valuation company-stated |
| Competitor feature and licence details | MEDIUM | Docs/vendor pages; Databend and Firebolt licence conflicting, must verify in repo |
| Iceberg/catalog adoption numbers | LOW-MEDIUM | One author-run survey, no sample size |
| Small-data prevalence | LOW-MEDIUM | Analyst blog citing unnamed data |
| Audience size and willingness to pay | LOW-MEDIUM | Inferred from competitor behaviour, no direct audience data |
| "No direct competitor in the niche" | MEDIUM | Absence of evidence in web search; not exhaustive |
| First-user tactics of comparable startups | LOW | Largely training knowledge; web search returned no HN/ClickBench launch data; Grafana/dbt integration points are untested assumptions |
| Beachhead recommendation | MEDIUM | Logic is sound from evidence, but not validated with real users; recommend 5-10 user interviews to confirm before roadmap lock |
| Distributed not needed for beachhead | MEDIUM | Market evidence only; owner decision exists and the technical case is out of scope here |

**Gaps and what might have been missed:** no data on Postgres-compatible-OLAP demand from forums or job postings; no pricing for ClickHouse Cloud versus self-host cost comparisons; VeloDB, Databend and Grafana/dbt integration facts not verified; the owner's own workloads are unknown. Validate with user interviews and a Hacker News "Show HN" test before locking v1 scope.
