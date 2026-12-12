# PSS class and master-course reporting

These reporting models supply the shared calculations for Instructor Class Insights and Site Admin Course Insights. The dashboard datasets bind the authenticated principal, dates and charts to these contracts.

| Current report | Stable row key | Measures |
| --- | --- | --- |
| `rpt_pss_class_course_grades_current` | Institution and CCX | Each minute, average the latest LMS grades of currently registered learners. A recorded zero counts and an unavailable grade is excluded. Includes the contributing learner count. |
| `rpt_pss_class_metrics` | CCX | Class dates, roster and readiness counts, risk, attention, all support reasons, grade and content progress, practice/final averages, weakest practice objective, final pass rate and delivery totals. Includes eligible classes with empty rosters or unverified inventory. |
| `rpt_pss_learner_progress` | CCX and registered actor | LMS course grade, distinct observed unit visits and applicable published units, readiness fraction/band/reason, score sums and counts, qualifying Final Exam attempts and learner pass outcome. The same actor ID can have memberships in several classes. |
| `rpt_pss_class_activity_delivery` | CCX and applicable published master subsection | Type, order, registration, observed and verified participants, completion and difficulty. Includes published activities with no sitting. Sort Quiz/Lab difficulty by `activity_sequence`. |

Each row carries its institution and master course. Scores and proportions are fractions on 0–1 except activity score columns ending in `_pct`, which use 0–100. Use IDs for identity and names for display.

The Navy practice heat map and class weakness chart use `rpt_pss_practice_subdomain_results`.
Group the eligible observations by their MeasureUp domain and subdomain IDs and divide the sum of
correct items by the sum of total items. The provider supplies the hierarchy for each test.
New masters require no domain records or cross-provider mappings from operators.

### Final Exam Attempts

`rpt_pss_final_exam_attempts` groups submitted, numbered Open edX Finals by institution,
CCX and attempt number. Filter by the authorized institution and CCX together. It reads
the last refresh of `rpt_pss_activity_attempts`. The score is a fraction averaged over
scored sittings. The passer count is distinct learners whose score reaches the CCX's
observed passing threshold at the start of the sitting. A pending grade or unknown
threshold makes the count unavailable when it could change the result.

A timed or proctored CCX Final exposes its Open edX submission ID. The source supports
whole-sitting grades for one synchronous, last-score CAPA problem or one individual
Open Response block. dbt matches the CCX, learner, subsection and attempt ID and uses
the highest source revision. A late regrade preserves the original sitting number
and week. A withdrawn or unavailable grade remains pending. A recorded zero with
a positive maximum contributes to the score average. Untimed subsections without
whole-submission evidence produce no sitting. Each eligible scored sitting has equal
weight in the class Final score KPI.

New masters require no per-course analytics configuration. Historical current grades
cannot reconstruct prior sittings, and destructive resets can erase responses. Only
source-linked grade revisions with surviving evidence can populate those scores.

## Upstream evidence

| Producer | Inputs used |
| --- | --- |
| [Class context](../context/README.md) | Eligible CCX and institution, local effective dates, resolved memberships, independently verified roster denominator and principal-to-class access. Observed resolved registrations can be known before the complete population is verified. |
| [Activity inventory](../core/README.md) | Published subsection catalog, exact publication and class applicability, order, current grading policy and source of the Final Exam rule. |
| [Scores and attempts](../scores/README.md) | Current learner/activity scores and distinct linked whole sittings, UTC starts, participation, eligible practice and qualifying final flags, provider pass evidence and verified version-specific cut scores. Bounded attempt coverage comes from the reconciled activity ledger. |
| [Readiness](../readiness/README.md) | `rpt_pss_learner_readiness_current` provides the per-membership fraction, band and unavailable reason. `rpt_pss_practice_subdomain_results` provides all eligible objective buckets. The class pools counts from every observed eligible subdomain for its registered learners, including subdomains outside each learner’s top three. Unresolved attempts or item mappings that could change the ranking keep the result unavailable. |
| LMS and Aspects | Current course-grade-calculated xAPI evidence supplies the LMS grade fraction. A recorded zero contributes to the mean. Missing or contradictory scores remain unavailable. Navigation counts unique visits to applicable published units. Use the exact CCX tree when available and the reviewed class applicability for a master fallback. |

## Authorization and time

Build the authorized relation from `int_pss_instructor_class_access` using the authenticated identity mapped by the integration. Pass only its `institution_id` and `ccx_id` to the calculation. Apply the same pair filter to direct reads of the three reporting tables. Restrict raw reporting and operator schema grants accordingly. The class-coverage adapter and the unlinked-attempt diagnostic live in the restricted schema and can identify individual actors. Repeated instructor assignments do not multiply facts. After the access relation reflects a revocation, the next scoped query excludes that class without waiting for a class snapshot refresh. [Principal lookup contract](../context/README.md)

| Query entry point | What changes with the selection |
| --- | --- |
| `pss_master_course_summary(authorized_classes, reporting_date)` | Computes distinct active classes and learners from authorized membership-level records. Effective start and end days are inclusive. Missing bounds produce a diagnostic count. A historical reporting date evaluates the current known bounds and membership snapshots. |
| `pss_class_activity_delivery(start_utc, end_utc, authorized_classes)` | Filters qualified sittings by UTC start before joining them to current eligible learners and published activities. The lower bound is inclusive and upper bound exclusive. A window can change the participant count, completion and observed attempt average. The current learner/activity difficulty average remains a snapshot. |
| `pss_class_delivery_by_type(authorized_classes, start_utc, end_utc)` | Reports completed, total and remaining for each activity type, including types with zero published activities. It also counts activities attempted by every observed learner and those whose exact completion is unknown. Omitting both dates uses the materialized current result. |
| Learner readiness and weakness for a selected period | Use the readiness scoped period macros when the analysis requires a newly calculated score or ranking. Filtering a class snapshot by refresh time does not recompute historical readiness. |

The packaged [master summary](../../../integration_tests/pss_reporting/fixture_models/fixture_reporting_master.sql) and [period delivery](../../../integration_tests/pss_reporting/fixture_models/fixture_reporting_period.sql) show calls with an authorized relation.

## Candidate definitions for Product review

| Decision | Calculation exposed for review |
| --- | --- |
| Readiness denominator | Count On Target, Borderline, At Risk and unavailable. Divide by observed registered learners with a calculated band at the latest readiness refresh. Report the number with no band alongside the denominator. Low starts at 80% On Target, Medium at 70%, and High is below 70%. A zero denominator leaves risk NULL. Medium and High need attention. For High risk, return every available Quiz, Lab or Practice Exam mean strictly below 70%. |
| Learners in multiple visible active classes | Count each registered actor once per master. A missing or conflicting membership band keeps that actor’s master readiness unavailable. Expose the two causes and any unverified roster separately. |
| Final Exam retakes and pass evidence | Divide distinct qualifying passers by distinct qualifying attempters. Any qualifying pass wins across visible memberships. Adjudicate a score using the rule for that exam. Disagreement with a recorded provider pass flag or unknown eligible evidence leaves the outcome unresolved if it could change the result. No attempters gives a NULL rate. Navy uses Open edX for its Final Exam. The current Aspects subsection score and CCX passing mark are available in the current scores report. A native timed or proctored submission establishes the attempt. An authoritative grade with the source attempt ID supplies its score. Ordinary current subsection grades lack this ID, so a sitting without a matching whole-exam grade has a pending outcome. An explicitly configured legacy MeasureUp final uses its own verified cut score. |
| Weighting | Practice and Final Exam means weight each eligible scored attempt equally. Quiz and Lab means weight each available current learner/activity score equally. An item-weighted practice subdomain uses pooled correct divided by pooled total. Show the counts and coverage status with the weakest subdomain. |
| Content progress | Divide distinct visited units by the applicable published units in the current CCX. Once a registered learner has a matched visit, other registered learners in the class can have zero observed progress. With no matched visits in the class, the ratio stays NULL unless the existing navigation coverage confirms a zero. A missing or empty unit denominator gives NULL. The class mean includes available learner ratios, including zeros. |
| Period scope and empty rosters | Use the current roster, publication and policy. Use UTC attempt windows and the configured reporting timezone for class dates (UTC by default). An empty roster retains its known activity total and has NULL completed/remaining. An incomplete inventory or unresolved roster cannot certify a class completion total. |

If A has one passer in one qualifying learner, and B has one passer in four, A's passer may also have failed in B. If the B passer is a different person, the combined population has two distinct passers in four distinct qualifying learners. The course rate is **50%**. The mean of the two class percentages would be **62.5%**. Restricting access to B returns **25%**.

## Reconciliation and refresh

For the current dashboard display `readiness_refreshed_at` in UTC. It comes from the readiness
materialization and passes through learner progress, including rows with no calculable band.
A class carries the oldest available membership snapshot. The master summary takes the oldest
snapshot used by either its active authorized classes or its deduplicated learner population.
An empty population with no source snapshot has a NULL timestamp. The verified registered
denominator remains available for metrics that require complete coverage.

On an existing deployment, rebuild `int_pss_reporting_unlinked_attempts` before the practice ranking to install the updated diagnostic column. Update the navigation view and the activity delivery query before rebuilding class metrics. Full-refresh `rpt_pss_learner_practice_weaknesses_current`, `rpt_pss_learner_readiness_current`, `rpt_pss_learner_progress` and `rpt_pss_class_metrics` in dependency order so the next scheduled refresh uses the updated columns and dependencies. Rebuilding the class metrics target allows its observed-attempt count to store NULL.

The default reporting graph uses the source records in ClickHouse. A new course
requires no CSV or history certificate. The catalog supplies the published
activities even when no learner has attempted them. For Quizzes and Labs built
with native problems, current delivery compares Open edX completion for that
publication with the resolved active licensed roster. One explicitly incomplete
roster member keeps the activity pending. A class of one has one remaining Quiz
before the learner completes it and zero afterward. An empty roster, incomplete catalog or missing
learner result can leave delivery unknown. Qualifying whole-activity attempts
continue to supply delivery where native completion is unavailable. Attempt counts
and UTC period reports retain their original sitting-based definition. A current
completion snapshot alone cannot establish when completion occurred.

For current MeasureUp Practice Exams and submitted Open edX Finals, the hourly
LMS observation enumerates the persisted provider attempt identities for the
active licensed roster in that CCX and publication. The restricted dbt view compares every provider
attempt ID and LMS user with the landed records, then applies the canonical
participation policy in delivery. An explicitly observed empty candidate set
establishes zero attempts. Missing source activities, mismatched attempts,
unresolved launches or identities, and observations older than two hours
withhold coverage at refresh. Publication changes invalidate earlier provider
claims. This current evidence supplies Remaining Activities. A UTC date filter
still requires independently covered attempt history, and per-attempt Final
grade evidence is a separate contract.

Use `activities_attempted_by_all_observed_learners` for activities where every
member of the nonempty, fully identified observed roster has a qualifying sitting.
For a Quiz or Lab, missing sittings are unknown unless the activity has independent
attempt coverage for the requested interval. If any listed activity has an unknown
result, the count for its type and the count for the class are NULL.
Until the full roster is known, those activities can also be counted in
`activities_with_unknown_completion`. Check `catalog_status` alongside
them because an incomplete catalog can omit activities. With a complete catalog
and nonempty resolved roster, the exact completed and remaining counts become
available when every activity has a known outcome.

Deployments that already reconcile history can explicitly supply
`pss_class_coverage_model` and `pss_activity_coverage_model`. Such claims apply
only to the named institution, CCX, publication and period or activity, and expire
at their declared cutoff. Without that historical evidence a missing Final sitting for a date window or an
entire class with no recorded visits remains unverified.

The Class Insights attempt snapshot and weekly trend read `rpt_pss_activity_attempts`. Its native submissions input and the attempt table use `pss_attempt_refresh`, which defaults to `EVERY 1 MINUTE`. The attempt table runs after native submissions. Both read the latest available course structure, publication history and eligible roster. A newly published activity or enrollment can first appear on a later refresh when its source becomes available. The average course grade card also refreshes every minute.

Other reporting tables use `pss_snapshot_refresh`, which defaults to `EVERY 5 MINUTE`. The unlinked-attempt report waits for the course structure. Delivery, learner progress, practice rankings and class metrics wait for the relevant upstream snapshots. Their ClickHouse `*_mv` definitions declare those dependencies. Set the two dbt variables independently when tuning an environment. Running dbt for the affected models applies the new schedules to existing materialized views.

Inspect `system.view_refreshes` for last success, duration, rows read, failures and the next scheduled refresh. Source export, upstream readiness, query time and dashboard polling all contribute to the elapsed time until a learner's result appears.

## Validation and release

Use the pinned dbt environment and Docker with local source directories for the deployment plugin containing the published-assignment DDL and the Aspects 3.0.3 migrations. The replay creates a disposable ClickHouse server and uses producer-schema records. Its extra dbt models implement caller scope and date selections outside deployment paths.

```sh
dbt deps
make validate
python scripts/validate_course_licensing_models.py
make format-check
dbt parse --profiles-dir .github --no-partial-parse
python integration_tests/pss_reporting/run.py \
  --tutor-pearson /path/to/deployment-plugin \
  --tutor-aspects /path/to/analytics-plugin
```

- [ ] **Staging.** Reconcile source records and timestamps with the reporting grain. Verify access grants and revocation, unequal/shared populations, grade and visit telemetry, exam eligibility/version, catalog coverage and unopened activities. Record source watermarks, two scheduled refreshes, representative read volume, memory, latency, freshness and existing Course Licensing/MeasureUp regression counts. Obtain Product decisions on the candidate definitions above.
- [ ] **Production.** After staging acceptance and release approval, repeat the scoped population, KPI, eligibility, access and freshness checks for an approved class. Attach the deployed revisions and evidence.
- **Rollback.** Restore affected dataset references to their previous revision. Revert the reporting definitions and, where required, remove only its refreshable views and their owned target tables in reverse dependency order. Preserve upstream relations and producer data.

### Delivery attempt date

The delivery chart selects the current licensed roster and published inventory even for a historical date filter. It counts distinct participating learners in a UTC interval that includes its start and excludes its end. The score for the period averages qualifying scored sittings. Clearing this filter restores the current delivery snapshot, including native whole-subsection completion.

The parameterized `rpt_pss_class_delivery_period(class_label, start_utc, end_utc)` view reads grouped learner sittings from `rpt_pss_delivery_period_evidence`. The latter refreshes after the shared class delivery snapshot. Its stable key is institution, CCX, publication and subsection. A matched LMS reconciliation of managed native exams establishes coverage from that publication through the source read only when the submitted IDs, licensed learners **and UTC starts** agree independently. A legacy observation has no start-time certificate. Apply the event-sink schema upgrade before deploying the new reconciliation exporter.

A complete nonempty roster can establish completion through positive dated evidence even without a coverage certificate. Missing telemetry that could change the result leaves the count unavailable. The same applies to ordinary CAPA Quizzes, Skillable Labs and MeasureUp Practice outside a verified coverage interval. Scoped positive submissions for the entire licensed roster can still establish completion for these activities. For a single-problem CAPA Quiz the available date is when Open edX received its whole submission. Enabling the MeasureUp launch tracker today does not establish historical coverage. The chart keeps known inventory totals for an empty roster.
