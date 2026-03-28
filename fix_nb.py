"""Fix remaining API mismatches in tutorial notebook."""
import json

with open("notebooks/01_comprehensive_tutorial.ipynb", encoding="utf-8") as f:
    nb = json.load(f)

FIXES = [
    # AggregateTransactionsRequest: agg_rules must be list[dict], not dict
    (
        "    agg_rules={'balance': 'mean', 'arrears_days': 'max'},",
        "    agg_rules=[{'source_column': 'balance', 'output_column': 'avg_balance', 'agg_type': 'mean'},\n"
        "              {'source_column': 'arrears_days', 'output_column': 'max_arrears', 'agg_type': 'max'}],",
    ),
    # add_fourier_features: 'quarter' is not a builtin extractor, use 'quarter_of_year'
    (
        "periods={'month': 12, 'quarter': 4},",
        "periods={'month': 12, 'quarter_of_year': 4},",
    ),
    # ExtensionJournalEntry fields: extension_batch_id (not batch_id), no rows_added
    (
        "print(f'batch_id      : {journal_entry.batch_id}')\n"
        "print(f'rows_added    : {journal_entry.rows_added}')\n"
        "print(f'extension_mode: {journal_entry.extension_mode}')",
        "print(f'batch_id      : {journal_entry.extension_batch_id}')\n"
        "print(f'extension_type: {journal_entry.extension_type}')\n"
        "print(f'extension_mode: {journal_entry.extension_mode}')",
    ),
    # MCP wrappers: ValidateRequest and CompressRequest need config_path; fix cell 91
    (
        "# 1. Validate\n"
        "val_req  = ValidateRequest(uri=agg_uri, backend='pandas')\n"
        "val_resp = validate_dataset(val_req)\n"
        "print(f'validate_dataset  \u2192 status={val_resp}')\n"
        "\n"
        "# 2. Compress\n"
        "comp_req  = CompressRequest(uri=agg_uri, output_uri=str(TMPDIR / 'mcp_compressed.parquet'),\n"
        "                             backend='pandas')\n"
        "comp_resp = compress_for_modeling(comp_req)\n"
        "print(f'compress_for_modeling \u2192 {comp_resp}')",
        "# 1. Validate (config_path is optional; omit to use defaults)\n"
        "val_req  = ValidateRequest(uri=agg_uri, config_path=None, backend='pandas')\n"
        "val_resp = validate_dataset(val_req)\n"
        "print(f'validate_dataset  status={val_resp.status}')\n"
        "\n"
        "# 2. Compress\n"
        "comp_req  = CompressRequest(uri=agg_uri, output_uri=str(TMPDIR / 'mcp_compressed.parquet'),\n"
        "                             config_path=None, backend='pandas')\n"
        "comp_resp = compress_for_modeling(comp_req)\n"
        "print(f'compress_for_modeling  compressed_row_count={comp_resp.compressed_row_count}')",
    ),
    # MCP wrappers: fix cell 92 (BuildPanelRequest and AggregateTransactionsRequest)
    (
        "# 3. Build panel\n"
        "panel_req  = BuildPanelRequest(\n"
        "    df=df_std,\n"
        "    entity_keys=['account_id'],\n"
        "    period_column='reporting_date',\n"
        "    backend='pandas',\n"
        ")\n"
        "panel_resp = build_panel_dataset(panel_req)\n"
        "print(f'build_panel_dataset \u2192 rows={len(panel_resp.df):,}')\n"
        "\n"
        "# 4. Aggregate\n"
        "agg_req  = AggregateTransactionsRequest(\n"
        "    df=df_std,\n"
        "    groupby_keys=['account_id'],\n"
        "    value_columns=['balance', 'arrears_days'],\n"
        "    backend='pandas',\n"
        ")\n"
        "agg_resp = aggregate_transactions(agg_req)\n"
        "print(f'aggregate_transactions \u2192 rows={len(agg_resp.df):,}  cols={list(agg_resp.df.columns)}')",
        "# 3. Build panel (URI-based)\n"
        "std_uri = str(TMPDIR / 'mcp_std.parquet')\n"
        "df_std.to_parquet(std_uri, index=False)\n"
        "panel_req  = BuildPanelRequest(\n"
        "    uri=std_uri,\n"
        "    entity_key='account_id',\n"
        "    period_col='reporting_date',\n"
        "    feature_cols=['balance', 'arrears_days'],\n"
        "    backend='pandas',\n"
        ")\n"
        "panel_resp = build_panel_dataset(panel_req)\n"
        "print(f'build_panel_dataset  status={panel_resp.status}')\n"
        "\n"
        "# 4. Aggregate transactions (URI-based)\n"
        "agg_out_uri = str(TMPDIR / 'mcp_agg_out.parquet')\n"
        "agg_req  = AggregateTransactionsRequest(\n"
        "    uri=std_uri,\n"
        "    output_uri=agg_out_uri,\n"
        "    groupby_keys=['account_id'],\n"
        "    agg_rules=[{'source_column': 'balance', 'output_column': 'avg_balance', 'agg_type': 'mean'},\n"
        "              {'source_column': 'arrears_days', 'output_column': 'max_arrears', 'agg_type': 'max'}],\n"
        "    backend='pandas',\n"
        ")\n"
        "agg_resp = aggregate_transactions(agg_req)\n"
        "print(f'aggregate_transactions  row_count_out={agg_resp.row_count_out}')",
    ),
    # VersionCompareResult: no schema_match, use schema_delta and row_count_base
    (
        "print(f'schema_match: {compare_result.schema_match}')\n"
        "print(f'row_count_base: {compare_result.row_count_base}')",
        "print(f'schema_delta  : {compare_result.schema_delta}')\n"
        "print(f'row_count_base: {compare_result.row_count_base}')\n"
        "print(f'row_count_delta: {compare_result.row_count_delta}')",
    ),
    # VersionMetadata: version_id -> dataset_version_id, parent_version_ids -> parent_dataset_version_ids
    (
        "print(f'NullVersionEngine version_id: {v_null.version_id}  (deterministic null ID)')",
        "print(f'NullVersionEngine version_id: {v_null.dataset_version_id}  (deterministic null ID)')",
    ),
    (
        "v2 = snap_engine.create_version('mortgages_model_ready', 'Mortgages Model Ready',\n"
        "                                  parent_version_ids=[v1.version_id],\n"
        "                                  run_id='ext-run-001', extra={'git_sha': 'def456'})\n"
        "\n"
        "print(f'Version 1 id: {v1.version_id}')\n"
        "print(f'Version 2 id: {v2.version_id}')\n"
        "print(f'V2 parent   : {v2.parent_version_ids}')",
        "v2 = snap_engine.create_version('mortgages_model_ready', 'Mortgages Model Ready',\n"
        "                                  parent_version_ids=[v1.dataset_version_id],\n"
        "                                  run_id='ext-run-001', extra={'git_sha': 'def456'})\n"
        "\n"
        "print(f'Version 1 id: {v1.dataset_version_id}')\n"
        "print(f'Version 2 id: {v2.dataset_version_id}')\n"
        "print(f'V2 parent   : {v2.parent_dataset_version_ids}')",
    ),
    (
        "    base_version_id=v1.version_id,\n"
        "    compare_version_id=v2.version_id,",
        "    base_version_id=v1.dataset_version_id,\n"
        "    compare_version_id=v2.dataset_version_id,",
    ),
    # Manual lineage: aggregate step missing source_level/target_level required by reproducer
    (
        "    parameters={'groupby_keys': ['account_id'], 'rules': ['avg_balance','max_balance']},",
        "    parameters={'source_level': 'account_period', 'target_level': 'account',\n"
        "                'groupby_keys': ['account_id'], 'rules': ['avg_balance','max_balance']},",
    ),
    # catalog.register: signature is register(dataset_id, df, ...) not register(df, dataset_id=...)
    (
        "catalog.register(df_agg2, dataset_id='mortgages_agg', version_id='v-001',\n"
        "                 run_id='tutorial-auto-001', backend=BackendType.PANDAS)",
        "catalog.register('mortgages_agg', df_agg2, version_id='v-001',\n"
        "                 run_id='tutorial-auto-001', backend=BackendType.PANDAS)",
    ),
    (
        "catalog.register(df_comp2, dataset_id='mortgages_agg', version_id='v-002',\n"
        "                 run_id='tutorial-auto-001', backend=BackendType.PANDAS)",
        "catalog.register('mortgages_agg', df_comp2, version_id='v-002',\n"
        "                 run_id='tutorial-auto-001', backend=BackendType.PANDAS)",
    ),
    (
        "    orig_catalog.register(df_comp_orig, dataset_id='mortgages_final',",
        "    orig_catalog.register('mortgages_final', df_comp_orig,",
    ),
    # build_cohort: wrong call signature + CohortConfig fields
    (
        "# Cohort: group accounts by origination quarter\n"
        "cohort_cfg = CohortConfig(\n"
        "    origination_date_col='origination_date',\n"
        "    cohort_period='Q',           # quarterly cohorts\n"
        "    cohort_label_col='cohort_qtr',\n"
        ")\n"
        "cohort_df = build_cohort(df_std, cohort_cfg, backend=BackendType.PANDAS)\n"
        "print('Cohort quarters:', cohort_df['cohort_qtr'].unique()[:5])",
        "# Cohort: group accounts by origination window\n"
        "# CohortConfig fields: origination_date_col, cohort_window_months, anchor_type\n"
        "cohort_cfg = CohortConfig(\n"
        "    origination_date_col='origination_date',\n"
        "    cohort_window_months=3,  # quarterly cohorts\n"
        ")\n"
        "cohort_df = build_cohort(df_std, entity_key='account_id', config=cohort_cfg,\n"
        "                         backend=BackendType.PANDAS)\n"
        "print('Cohort cols:', list(cohort_df.columns))\n"
        "print('Cohort sample rows:', len(cohort_df))",
    ),
    # build_snapshot: wrong call signature + SnapshotConfig fields
    (
        "# Snapshot: point-in-time view (latest status per account)\n"
        "snap_cfg = SnapshotConfig(\n"
        "    entity_key='account_id',\n"
        "    event_date_col='reporting_date',\n"
        "    snapshot_date='2023-12-01',\n"
        ")\n"
        "snapshot_df = build_snapshot(df_std, snap_cfg, backend=BackendType.PANDAS)\n"
        "print(f'Snapshot rows: {len(snapshot_df):,}  (should equal N_ACCOUNTS={N_ACCOUNTS})')",
        "# Snapshot: point-in-time view\n"
        "# SnapshotConfig fields: reporting_date_col, reporting_dates, lookback_periods\n"
        "snap_cfg = SnapshotConfig(\n"
        "    reporting_date_col='reporting_date',\n"
        "    reporting_dates=['2023-12-01'],\n"
        ")\n"
        "snapshot_df = build_snapshot(\n"
        "    df_std,\n"
        "    entity_key='account_id',\n"
        "    event_date_col='reporting_date',\n"
        "    config=snap_cfg,\n"
        "    backend=BackendType.PANDAS,\n"
        ")\n"
        "print(f'Snapshot rows: {len(snapshot_df):,}')",
    ),
]

for cell in nb["cells"]:
    if cell["cell_type"] != "code":
        continue
    src = "".join(cell["source"])
    original = src
    for old, new in FIXES:
        src = src.replace(old, new)
    if src != original:
        cell["source"] = [src]

with open("notebooks/01_comprehensive_tutorial.ipynb", "w", encoding="utf-8") as f:
    json.dump(nb, f, indent=1)

print("Done")
