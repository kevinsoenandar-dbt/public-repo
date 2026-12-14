# Results (dbt 2.1.0.dev20261210, State enabled, compare_selected_columns: true)

Decision = what `dbt run` did. Read cols: id, amount. Unread cols: status, region.
Source data never modified. Baseline reset and settled (all reused) before each case.

| TC | Scenario | Change | Expected | Actual | Pass |
|----|----------|--------|----------|--------|------|
| TC1 reorder | S1 named | unread (swap status/region) | Reuse | Reused | yes |
| TC1 reorder | S1 named | read (amount before id) | Reuse (unclear) | Reused | n/a, output cols explicit |
| TC1 reorder | S2 star | unread | Rebuild | Rebuilt | yes |
| TC1 reorder | S2 star | read | Rebuild | Rebuilt | yes |
| TC1 reorder | S3a cte named | unread | Reuse | Reused | yes |
| TC1 reorder | S3a cte named | read | Reuse (unclear) | Reused | n/a |
| TC1 reorder | S3b cte star | unread | Reuse | Reused | yes |
| TC1 reorder | S3b cte star | read | Reuse (unclear) | Reused | n/a |
| TC2 edit | S1 named | unread (upper(status)) | Reuse | Reused | yes |
| TC2 edit | S1 named | read (amount + 1) | Rebuild | Rebuilt | yes |
| TC2 edit | S2 star | unread | Rebuild | Rebuilt | yes |
| TC2 edit | S2 star | read | Rebuild | Rebuilt | yes |
| TC2 edit | S3a cte named | unread | Reuse | Reused | yes |
| TC2 edit | S3a cte named | read | Rebuild | Rebuilt | yes |
| TC2 edit | S3b cte star | unread | Reuse | Reused | yes |
| TC2 edit | S3b cte star | read | Rebuild | Rebuilt | yes |

Raw logs: `results/raw/`.

## Observations
- No false reuse seen: every read-column edit rebuilt downstream.
- CTE with `select *` inside (S3b) is traced through to the named columns, so it reuses like S1.
- S2 explain wording is inconsistent: it reports "columns the model reads from this dependency are unchanged [SUCCESS]" but still executes on "an upstream model query has changed [FAIL]" (message says columns it reads are affected).
- `explain` run after `dbt run` still reports the upstream model as query-changed (run config shows "defer to target: prod", so it may compare against prod state). Worth confirming.
- Run configuration shows "freshness tolerance: 2700 seconds" although `lag_tolerance: "0s"` is set, so the setting may not apply. Irrelevant here (no data changes) but matters for the page's data-change examples.

## TC3: columns used only in a clause (join / where / window)

`tc3_base` columns: id, amount, status, region. Clause columns are not in the select list.
S4 = join to `dim_region` on `region`. S5 = `where status = 'open'`. S6 = `partition by region order by amount`.

| Variant | S4 join (region) | S5 where (status) | S6 window (region) |
|---------|------------------|-------------------|--------------------|
| edit_region | Rebuilt (expected) | Reused (expected) | Rebuilt (expected) |
| edit_status | **Rebuilt (expected reuse)** | Rebuilt (expected) | Reused (expected) |
| edit_amount (control) | Rebuilt (expected) | Rebuilt (expected) | Rebuilt (expected) |

### Finding
S4 rebuilt on an edit to `status`, which the model never reads. The explain output has no column-level analysis for S4
(no "columns the model reads from this dependency" line, unlike S1/S3), only "an upstream model query has changed [FAIL]".
So column-level reuse does not appear to apply to this join model. Unisolated: could be the join, the two upstream
parents, or the table alias (`a.`). Next step: split these apart.
