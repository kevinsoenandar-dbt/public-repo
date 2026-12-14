# dbt State: column-level reuse testing

Test bed for the `compare_selected_columns` flag (internal alpha).

## Design

- **Test cases** (what changes upstream): TC1 reorder, TC2 edit expression. (Rename is out of scope: renaming a read column forces a downstream code edit, so it always rebuilds, and renaming an unread column is covered by TC2 unread.)
- **Scenarios** (how the downstream model reads columns):
  - S1 plain named select
  - S2 `select *`
  - S3a CTE selecting named columns
  - S3b CTE doing `select *`, outer query selecting by name
- Each test case runs against each scenario twice: changing a **read** column or an **unread** column.
- Upstream columns: `id`, `amount` (read by S1/S3a/S3b), `status`, `region` (never read). S2 reads everything, so it has no unread variant.

Models: `tc{n}_base` (upstream, in `models/base`) and `tc{n}_s{x}_*` (downstream, in `models/downstream`).

## Workflow

1. Run `scripts/setup_source.sql` in Snowflake once. Do not touch the source table afterwards.
2. `dbt build` on the baseline. If starting from scratch, reuse is visible immediately. For a rerun after enabling the flag, run twice first.
3. `scripts/apply_variant.sh tc1 unread` (or `read`).
4. `dbt build`, then `dbt-state explain` and `dbt explain --verbose` per downstream model. Log in `results/matrix.md`.
5. Verify downstream contents against a full rebuild (`--full-refresh` or clone to a scratch schema). False reuse (stale data) matters more than a missed reuse.
6. `scripts/apply_variant.sh tc1 baseline` and rebuild before the next case.
