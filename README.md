# Governed Lakehouse on Databricks

A Medallion lakehouse for a fictional Brazilian fintech, built on Databricks with **Unity Catalog governance**: least-privilege access by group, LGPD-oriented data classification, tag-driven column masking, row-level security, data quality quarantine and documented ownership.

> **Status:** work in progress. Phases 0–3 are done; the governance dashboard (phase 4) is next.
> All data is synthetic, generated inside the project. No real personal data is used.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Source systems (simulated)"]
        CRM["CRM<br/>customers · JSON"]
        ERP["ERP<br/>charges · CSV"]
        GW["Payment gateway<br/>payments · JSON"]
    end

    subgraph UC["Unity Catalog · catalog fintech_dev"]
        L["landing<br/>(volume, raw files)"]
        B["bronze<br/>raw tables, all strings,<br/>source file + load time"]
        S["silver<br/>clean, typed, deduplicated<br/>+ quarantine"]
        G["gold<br/>star schema + monthly KPIs<br/>(no personal data)"]
        GOV["governanca<br/>masking and row filter functions"]
    end

    CRM --> L
    ERP --> L
    GW --> L
    L -- "Auto Loader<br/>(incremental)" --> B
    B -- "quality rules" --> S
    S -- "dimensional model" --> G
    GOV -. "column masks" .-> B
    GOV -. "column masks" .-> S
    GOV -. "row filter" .-> G
```

## What this project demonstrates

| Topic | How |
| --- | --- |
| Medallion architecture | `landing → bronze → silver → gold`, one schema per layer |
| Incremental ingestion | Auto Loader with checkpoints: a second batch loads only new files (verified: batch 1 row counts unchanged after batch 2) |
| Data quality | Rules in Silver; bad records go to a **quarantine table with the rejection reason** instead of being silently dropped |
| Dimensional modeling | `dim_cliente`, `fato_cobrancas` and monthly KPIs (issued, received, overdue, default rate) |
| Data minimization (LGPD) | Gold has no personal data; analysts never need to touch PII |
| Classification | Column tags: `classificacao` (personal / financial) and `tipo_dado_pessoal` |
| Policy as code | Masks are applied **from the tags**: the script reads `information_schema.column_tags` and sets the matching mask, so a newly tagged column is protected automatically |
| Row-level security | Product teams see only their product's rows in Gold |
| Least privilege | Six groups, each with only the access it needs (see below) |
| Ownership | Schemas, tables, volumes and policy functions owned by a group, not a person |
| Documentation | Every table and every Silver/Gold column has a description |

## Data and quality results

Three source systems export files in two batches: an initial load (up to 2026-09-30) and an incremental load (October 2026, with new customers, customers who changed e-mail or income, and new charges and payments).

Quality issues are injected on purpose, because real data is messy:

| Issue | Handling | Result (latest run) |
| --- | --- | --- |
| Duplicate exports | Deduplicated by key, latest version kept | customers 5,229 → 5,000 |
| CPF with and without punctuation | Normalized to digits | all rows |
| Invalid CPF check digits | Kept and flagged (`cpf_valido = false`): the customer exists, the data needs fixing | 33 customers |
| Charge with non-existent customer | Quarantined | 86 charges |
| Zero or negative amount | Quarantined | 120 charges |
| Payment for a rejected charge | Quarantined | 67 payments |
| Missing e-mail, lowercase state, two date formats | Standardized, kept | 45 without e-mail |

The synthetic default rate depends on product, income and region, so the indicators tell a realistic story (e.g. 20.4% for income up to R$ 2k vs 7.2% above R$ 10k).

## Governance model

| Group | Access | Personal data |
| --- | --- | --- |
| `engenharia_dados` | All layers, read/write, owner of the objects | **Masked** |
| `servico_pipeline` | Same as engineering; stands in for a service principal | Unmasked (documented exception, so the pipeline can process the data) |
| `auditoria` | Read-only on Silver and Gold | Unmasked |
| `analistas` | Read-only on Gold, all products | No PII in Gold |
| `area_credito` / `area_cartoes` | Read-only on Gold, **only their product's rows** | No PII in Gold |

Masks by data type: name → first name only; CPF → last 2 digits; e-mail → first letter + domain; phone → last 4 digits; birth date → generalized to the year; income → hidden.

### Tested profiles

| Profile | Silver (PII) | Gold |
| --- | --- | --- |
| Product team (`area_credito`) | Access denied (no `USE SCHEMA`) | Only `EMPRESTIMO` rows (14,390, same total engineering sees for that product) |
| Engineering | Visible, **masked** | All products |
| Audit | Visible, unmasked | All products |

### Lessons learned

- **Ownership must be consistent along the whole chain.** Masks and row filters run with the rights of the *function owner*. When the policy functions were still owned by a person who later left the engineering group, the row filter failed for everyone. Fix: policy functions are owned by the same group as the tables.
- **The pipeline is also subject to masks.** If the identity that builds Silver cannot see unmasked data, it writes masked values into the next layer. Hence the dedicated pipeline identity.
- **Group membership changes are not instant.** In this workspace they took from ~2 to ~40 minutes to apply to `is_account_group_member()`.

## How to run

Import the `notebooks/` folder into a Databricks workspace (Free Edition works) and run, in order:

| Notebook | What it does |
| --- | --- |
| `_config` | Shared settings (catalog per environment, paths, reference date) |
| `01_preparar_ambiente` | Creates catalog, schemas and volumes |
| `02_gerar_dados_origem` | Generates source files; run with `lote = 1`, then `lote = 2` |
| `03_ingerir_bronze` | Auto Loader ingestion into Bronze (run after each batch) |
| `04_silver` | Cleaning, CPF validation, quarantine |
| `05_gold` | Dimension, fact and monthly KPIs |
| `06_governanca` | Policy functions, descriptions, tags, masks, row filters, grants, ownership |
| `07_teste_perfis` | Shows what the current user can see |
| `99_apagar_dados` | Drops the catalog to start over (requires confirmation) |

Before `06_governanca`, create the six groups listed above. Code comments are in Portuguese; this README is in English.

## Limitations

- **Free Edition:** a single user plays every role by joining and leaving groups; there is no account console, SSO or SCIM sync. In a company, groups would come from the identity provider (e.g. Microsoft Entra ID) and the pipeline would run as a service principal.
- **No billing data:** the free tier is not billed, so cost-per-team (showback) cannot be measured with real numbers. The dashboard will show usage per group instead, and no cost figures will be invented.
- **Full refresh:** Silver and Gold are rebuilt on each run, which is fine at this volume. At scale, they would be incremental with `MERGE`.

## Roadmap

- [ ] Governance dashboard: documentation and classification coverage, access by group, lineage, default-rate KPIs
- [ ] Orchestrate the notebooks as a Databricks Job
- [ ] Deploy with Databricks Asset Bundles and CI
- [ ] Customer history (SCD type 2)
