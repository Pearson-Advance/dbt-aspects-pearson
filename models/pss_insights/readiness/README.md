# PSS learner readiness and weaknesses

Use the PSS readiness score to explain a registered learner's standing in one CCX. Use the complete practice and Quiz detail to identify specific objectives for review. The separate MeasureUp enrollment status is available from `rpt_measureup_exam_readiness`. [Scores and attempts](../scores/README.md)

## Reporting contracts

| Relation | Stable grain | What to consume |
| --- | --- | --- |
| `rpt_pss_learner_readiness_current` | One registered `(ccx_id, actor_id)` | Nullable `readiness_score` on 0–1, `readiness_status`, `readiness_unavailable_reason`, contributing weight and each type's status, score, policy weight, sitting and activity counts. `readiness_refreshed_at` is the UTC time the snapshot calculation started. |
| `rpt_pss_practice_subdomain_results` | One MeasureUp `attempt_key` × provider domain/subdomain ID pair, including an unattributed bucket | UTC attempt start, original attempt and test IDs, outcome counts, coverage, ratio and weak flag. Read all rows for a sitting. The observed counts aid investigation when final counts are unavailable. |
| `rpt_pss_learner_practice_weaknesses_current` | One registered `(ccx_id, actor_id)` | `ranking_status` and up to three tuples of domain ID, subdomain ID, label, pooled correct, pooled total and score. Inspect the status even when the array is empty. |
| `rpt_pss_quiz_subdomain_results` | Scoped learner and Quiz sitting × provider/taxonomy/domain/subdomain | Allocated observed numerator and denominator, distinct item count, nullable score and weak flag, version, rule and coverage. NULL IDs preserve domain-only, unmapped or unverified evidence. |

Each output carries institution, CCX and master course. Filter on authorized **institution and CCX pairs** before aggregating or returning learner records. Instructor assignments can produce multiple grants for one class. Use membership in the authorized set to avoid multiplying rows. One actor registered in two classes has two independent memberships. For authenticated principal lookup and restricted relations, use the [class access contract](../context/README.md).

## Reproducing a score

1. For Quiz and Lab, take one current activity score per registered learner, CCX and subsection. A native Open edX subsection grade establishes observed activity for current readiness. Only qualifying sitting records increment sitting counts. When a selected score uses MeasureUp evidence, its source attempts must qualify. Average the scored subsections equally within each type. Exclude Final Exam.
2. Pool eligible practice questions as `sum(correct_items) / sum(total_items)`. A known question with unknown objective can still contribute to whole-attempt performance. An unresolved denominator blocks the contribution. For a practice subdomain, pool the same two counts across eligible sittings. Return scores below 0.70 in ascending order, breaking ties by stable provider subdomain ID. Separate database identities in different test versions remain separate even if their labels coincide.
3. Multiply each participating type's fraction by its current course weight, sum the products and divide by the sum of those weights. A zero-score attempted Lab enters both the calculation and the denominator. A type with no observed activity contributes no weight. A master with only a published, 100%-weighted Quiz can produce current readiness immediately after the first grade. For a partially classified publication, current readiness can use identified subsections with known weights. An ambiguous sitting for that learner remains unresolved. An unfinished MeasureUp Practice Exam starts contributing once its eligible results arrive. Compare the unrounded result with 0.70 (On Target) and 0.60 (Borderline). Lower calculated scores are At Risk. A learner with no observed activity receives a NULL score and band. Missing Studio weights for an observed type, unresolved eligibility, incomplete practice items and conflicting scores also yield NULL with a specific reason.

For Quiz/Lab/Practice/Final weights 20/30/40/10, a 60% Quiz and practice scores of 1/2 and 8/10 give a practice fraction of 9/12. Weighted readiness is 42/60 = **0.70, On Target**. An eligible zero-score Lab changes it to 42/90, **At Risk**. Display rounding must happen after band assignment.

## Selected periods

Pass the authorized class relation and SQL expressions for both UTC bounds into `pss_learner_readiness` or `pss_practice_weaknesses_for_period`. For example, the following returns the results for one UTC day. In this example, `authorized_classes` is a relation supplied by the caller and contains the authenticated principal’s class context access rows. The [scoped replay model](../../../integration_tests/pss_readiness/fixture_models/fixture_period_readiness.sql) shows the same call with a dbt relation.

```sql
{{ pss_learner_readiness(
    "authorized_classes",
    "toDateTime64('2026-11-02 00:00:00', 6, 'UTC')",
    "toDateTime64('2026-11-03 00:00:00', 6, 'UTC')"
) }}
```

The lower bound is inclusive and the upper bound exclusive. Both queries recompute from dated sittings using the current roster, course policy and latest surviving source corrections. The start selects a sitting. Under the latest-finished rule, the latest eligible finish before the exclusive end can supply the score. When the available history cannot establish a score by that time, the affected contribution is unavailable. For chart-level Quiz or practice attempt detail, scope the same institution/CCX pairs before filtering `attempted_at` by the same bounds. This selects sittings by start time and returns their latest corrected detail. Study-period Quiz outcome timestamps require their own source evidence. Missing attempt times cannot establish absence in a window. A subsection grade alone cannot establish a dated sitting. Current-only LMS results can yield `period_score_history_unavailable`. A period with no observed eligible sittings returns `no_eligible_attempts`. Late-arriving evidence can change either result. The historical calculation uses the available evidence without operator confirmation. Installations with existing reconciled history can expose it for auditing through `pss_readiness_history_coverage_model`. A historical roster or policy reconstruction requires separately versioned inputs.

## Evidence and decisions

| Owner | Decision and current behavior |
| --- | --- |
| PSS Product and scoring owner | Different Quiz or Lab subsections carry equal weight within their type. The score model resolves each activity's official score before aggregation. Agreement is the default for multiple same-activity score sources. Conflicts remain unavailable and an existing source policy may resolve them. See the [score configuration](../scores/README.md). |
| Product and provider data owner | For an eligible, finished MeasureUp Practice Exam the default denominator includes all exported question results. Question outcomes `pass` and `fail` use the provider score. A score of 1 counts as correct. Partial credit and questions marked `unanswered` contribute only to the denominator. Existing `pss_practice_item_rules` can still select `scored_only` or `all_exported`. Unknown statuses, invalid scores, conflicting results and missing question evidence keep the affected total unresolved. |
| Content, Product and Data | Practice domains and subdomains follow MeasureUp's test and attempt records. Studio Quiz tag metadata is available by source taxonomy without a manual list. On a verified native Quiz sitting, a response with one approved objective keeps its source points. An existing `equal_points` override in `pss_quiz_weakness_rules` splits earned and possible points over multiple distinct objectives after removing redundant parents. MeasureUp `binary_0_1` accepts a pass with score 1 or a fail with score 0 on a verified provider version. Domain-only scores retain the domain. Approve a historical mapping and a separate crosswalk before comparing Studio and provider objectives. |

Learner readiness uses observed activity and the grading policy published in Studio, including for a newly published master. Practice weakness rankings use eligible observed question counts in each learner’s authorized CCX. A selected period needs a sitting start within the UTC bounds and its completed results before the exclusive end. A known eligible sitting with missing question detail, ambiguous attribution or unclear timing preserves the unavailable reason.

Native xAPI identifies an evaluated problem and its response time. To attribute it to a whole Quiz sitting, a deployment can provide `pss_native_quiz_context_model` with the registered actor and CCX, selected statement, sitting key and start, original problem and subsection, publication and evidence reference. The source usage key must match that problem in the master or the same CCX. The publication must establish that the Quiz applied to this class.

For source-level Quiz detail, `int_pss_native_quiz_item_attribution` retains the response points
once per class and statement. Its `response_quiz_block_id` identifies the published Quiz at response time.
The `source_tags` array contains the observed tags with their taxonomy and parent, including multiple
assignments to one problem. Use `source_tags_status` to distinguish an observed empty array from missing
dictionary or export evidence. Scope this restricted view to the caller's authorized class and institution.

For each selected response, use the last Aspects course export observed at or before the xAPI statement time. Read the problem’s subsection and objectives from that export. An explicit empty tag array produces an unmapped item. A missing response timestamp, course export, problem or usable mapping produces a coverage gap. A later removal or move retains the earlier allocations. Changes become visible when an export captures them. A tag added and removed between two exports leaves no observation. The restricted attribution model exposes the dump UUID, observation time and coverage reason. An optional independent mapping reference and objective list can corroborate the observed version. A disagreement with that version withholds the assignment. The optional adapter and tested input columns are documented in the [Quiz model schema](quiz/_quiz__models.yml).

## Refresh and verification

The reporting tables and shared readiness evidence use scheduled replacement refreshes. Source corrections and tombstones enter the next successful dependency chain. The practice results follow the attempt materialization. The practice ranking follows the practice detail, canonical attempts and restricted MeasureUp attribution gaps. The Quiz result waits for the attempt, native/provider item, course tag capture and resolved objective materializations. The readiness evidence waits for current activity scores, attempts and practice detail. Current learner readiness follows that evidence and course structure. Each membership in a replacement receives the same UTC `readiness_refreshed_at`, including learners without a score. Querying the dashboard later preserves that timestamp. Source event times and delivery delays can differ from it. Read `system.view_refreshes` for actual last success, duration, rows and failures. The configured schedule describes cadence. Source export delays and upstream refresh failures affect observed freshness.

For an installation with previous PSS models, use the deployment’s existing profile. Rebuild the tag history and current catalog, then recreate the changed evidence and readiness targets in dependency order.

```sh
dbt run --select int_pss_course_tag_captures int_pss_quiz_problem_objectives int_pss_quiz_item_subdomain_map int_pss_quiz_item_subdomain_coverage
dbt run --full-refresh --select int_pss_native_item_evidence int_pss_native_quiz_item_attribution int_pss_quiz_objective_items rpt_pss_quiz_subdomain_results int_pss_readiness_evidence rpt_pss_learner_readiness_current rpt_pss_learner_practice_weaknesses_current
```

Run the replay from this repository with Docker, the pinned dbt packages, local source directories for the deployment plugin containing the assignment type table DDL and the Aspects 3.0.3 migrations.

```sh
dbt deps
python integration_tests/pss_readiness/run.py \
  --tutor-pearson /path/to/deployment-plugin \
  --tutor-aspects /path/to/analytics-plugin
```

The fixture creates a disposable ClickHouse and builds the actual dbt graph. It exercises the interval and authorization entry points, provider readiness, and repeated replacement refreshes. Fixture-only models live outside the production dbt project paths.

- [ ] On staging, reconcile at least one learner's original sitting, eligible question counts, weight, band and ordered weaknesses. Compare full objective row counts, check a second class with different access, and record source watermarks, last successful dependent refresh and representative runtime.
- [ ] Before class reporting and the dashboard datasets consume these models, check unavailable coverage end to end. Class weakest-subdomain consumers must propagate unresolved objective/denominator evidence before pooling. Restrict access to the underlying tables and restricted diagnostics.
- [ ] After staging acceptance and release approval, repeat the scoped checks for an approved production class. For rollback, revert consumers to their prior definitions, remove the readiness refreshable views in reverse dependency order, then their targets and auxiliary views. Preserve the shared upstream contract and producer records.
