# Databricks notebook source
# MAGIC %md
# MAGIC # InferMissingRows — SimpleAWGold
# MAGIC
# MAGIC Final post-step of a model run: inserts dimension rows for the keys that fact
# MAGIC notebooks staged in `<Dimension>_InferStage` and found missing, so that
# MAGIC fact-dimension joins never produce NULLs. Run by RunAllNotebooks after every
# MAGIC table notebook has finished.

# COMMAND ----------

# ── Environment Resolution ─────────────────────────────────────────────────
_bion_env = "dev"

_ENV_CONFIG = {
    "dev":  {
        "catalog":             "gold",
        "database":            "yagoldmodel2",
        "storage_account":     "",
        "container":           "",
        "folder_path":         "",
        "volume_name":         "",
        "source_catalog":      "silver",
        "source_database":     "yasilvermodel",
        "source_secret_scope": "",
        "dest_secret_scope":   "",
        "dest_root":           "",
    },
}
if _bion_env not in _ENV_CONFIG:
    raise ValueError(f"[BION] Unknown environment '{_bion_env}'. Available: {list(_ENV_CONFIG)}")

_env_cfg = _ENV_CONFIG[_bion_env]
catalog             = _env_cfg["catalog"]
database            = _env_cfg["database"]
storage_account     = _env_cfg["storage_account"]
container           = _env_cfg["container"]
folder_path         = _env_cfg["folder_path"]
volume_name         = _env_cfg["volume_name"]
# Empty source catalog / schema mean the destination (resolved once, here).
source_catalog      = _env_cfg["source_catalog"] or catalog
source_database     = _env_cfg["source_database"] or database
source_secret_scope = _env_cfg["source_secret_scope"]
dest_secret_scope   = _env_cfg["dest_secret_scope"]
dest_root           = _env_cfg["dest_root"]

# Fail fast with a clear message rather than emit `..TableName` into SQL
if not catalog or not database:
    raise ValueError(f"[BION] Environment '{_bion_env}' resolved with empty catalog={catalog!r} / database={database!r}. Set dest_catalog and target_database in the global destination block of settings.yaml (or in the environment profile).")

# Substitution helper — resolves the known {token} placeholders in user-supplied
# text (paths, queries, patterns) against the variables above. Anything else in
# braces ({}, {0}, {a,b}, unknown names) is left untouched.
def bion_subst(_s):
    if not isinstance(_s, str) or '{' not in _s:
        return _s
    import re as _re
    _vals = {
        "catalog": catalog,
        "database": database,
        "source_catalog": source_catalog,
        "source_database": source_database,
        "storage_account": storage_account,
        "container": container,
        "folder_path": folder_path,
        "volume_name": volume_name,
        "source_secret_scope": source_secret_scope,
        "dest_secret_scope": dest_secret_scope,
        "dest_root": dest_root,
    }
    return _re.sub(
        r"\{(" + "|".join(_vals) + r")\}", lambda _m: str(_vals[_m.group(1)]), _s
    )

# Resolve path tokens inside the profile's folder_path / volume_name values.
folder_path = bion_subst(folder_path)
volume_name = bion_subst(volume_name)

print(f"[BION] Environment: {_bion_env} | catalog: {catalog}")

# COMMAND ----------

_infer_errors: list[str] = []

# COMMAND ----------

# DimCustomer: insert the staged members that are still missing, then clear the stage
try:
    spark.sql(f"""
        INSERT INTO {catalog}.{database}.DimCustomer
          (`CustomerKey`, `CustomerKey_Id`, `CustomerID`, Audit_CreatedDateTime, Audit_ModifiedDateTime, Audit_IsInferred, `Audit_IsUnknown`)
        SELECT s.`CustomerKey`, MAX(s.`CustomerKey_Id`), MAX(s.`CustomerID`), current_timestamp(), current_timestamp(), true, MAX(s.`Audit_IsUnknown`)
        FROM {catalog}.{database}.DimCustomer_InferStage s
        LEFT ANTI JOIN {catalog}.{database}.DimCustomer d ON s.`CustomerKey` = d.`CustomerKey`
        GROUP BY s.`CustomerKey`
    """)
    spark.sql(f"""
        MERGE INTO {catalog}.{database}.DimCustomer_InferStage s
        USING (SELECT DISTINCT d.`CustomerKey` FROM {catalog}.{database}.DimCustomer d LEFT SEMI JOIN {catalog}.{database}.DimCustomer_InferStage x ON d.`CustomerKey` = x.`CustomerKey`) d
        ON s.`CustomerKey` = d.`CustomerKey`
        WHEN MATCHED THEN DELETE
    """)
    print('DimCustomer: inferred rows inserted, stage cleared')
except Exception as _e:
    _infer_errors.append('DimCustomer: ' + str(_e))
    print('ERROR DimCustomer: ' + str(_e))

# COMMAND ----------

# DimProduct: insert the staged members that are still missing, then clear the stage
try:
    spark.sql(f"""
        INSERT INTO {catalog}.{database}.DimProduct
          (`ProductKey`, `ProductKey_Id`, `ProductID`, Audit_CreatedDateTime, Audit_ModifiedDateTime, Audit_IsInferred, `Audit_IsUnknown`)
        SELECT s.`ProductKey`, MAX(s.`ProductKey_Id`), MAX(s.`ProductID`), current_timestamp(), current_timestamp(), true, MAX(s.`Audit_IsUnknown`)
        FROM {catalog}.{database}.DimProduct_InferStage s
        LEFT ANTI JOIN {catalog}.{database}.DimProduct d ON s.`ProductKey` = d.`ProductKey`
        GROUP BY s.`ProductKey`
    """)
    spark.sql(f"""
        MERGE INTO {catalog}.{database}.DimProduct_InferStage s
        USING (SELECT DISTINCT d.`ProductKey` FROM {catalog}.{database}.DimProduct d LEFT SEMI JOIN {catalog}.{database}.DimProduct_InferStage x ON d.`ProductKey` = x.`ProductKey`) d
        ON s.`ProductKey` = d.`ProductKey`
        WHEN MATCHED THEN DELETE
    """)
    print('DimProduct: inferred rows inserted, stage cleared')
except Exception as _e:
    _infer_errors.append('DimProduct: ' + str(_e))
    print('ERROR DimProduct: ' + str(_e))

# COMMAND ----------

if _infer_errors:
    raise RuntimeError('InferMissingRows failed: ' + chr(10).join(_infer_errors))
print("InferMissingRows complete.")