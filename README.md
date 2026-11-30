# Governed Lakehouse on Databricks

A Medallion lakehouse for a fictional Brazilian fintech, built on Databricks with **Unity Catalog governance**: least-privilege access by group, LGPD-oriented data classification, tag-driven column masking, row-level security, data quality quarantine and documented ownership.

> **Status:** pipeline, governance and the governance dashboard are done. Next steps are in the [roadmap](#roadmap).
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
        P["painel<br/>governance metrics"]
    end

    SYS["System tables<br/>audit · lineage · usage"]
    D["Governance dashboard<br/>(AI/BI)"]

    CRM --> L
    ERP --> L
    GW --> L
    L -- "Auto Loader<br/>(incremental)" --> B
    B -- "quality rules" --> S
    S -- "dimensional model" --> G
    GOV -. "column masks" .-> B
    GOV -. "column masks" .-> S
    GOV -. "row filter" .-> G
    SYS --> P
    P --> D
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
| Documentation | Every table and every column, in all three layers, has a description (88 of 88 columns) |
| Lineage | Table and column lineage from Unity Catalog system tables, used to prove that no raw personal data reaches Gold |
| Audit | Access events from `system.access.audit`, split into allowed and denied |
| Governance dashboard | One page with coverage, access, personal data path, a business KPI and compute usage (see below) |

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

## Governance dashboard

The notebook `09_painel_governanca` reads the Unity Catalog system tables and builds a small `painel` schema (coverage, access, lineage, personal data path, daily usage). An AI/BI dashboard sits on top of it.

![Governance dashboard](painel/dashboard.png)

| Indicator | Result | Source |
| --- | --- | --- |
| Tables with description and group owner | 10 of 10 | `information_schema.tables` |
| Columns with description | 88 of 88 (was 63% before Bronze columns were documented) | `information_schema.columns` |
| Personal data columns masked | 12 of 12 | `information_schema.column_tags` + `column_masks` |
| Raw personal data in Gold | **0** (2 columns arrive only in generalized form: income band and age band) | `system.access.column_lineage` |
| Denied access events | 38 | `system.access.audit` |

How to read it:

- **Personal data path:** every personal column is followed from Bronze to its last destination. Each hop is labeled `bruto` (raw copy) or `derivado` (transformed, e.g. CPF → a validity flag, birth date → age band). The rule "no raw personal data in Gold" is checked by a query, not by trust.
- **Denied access:** almost all denials happened on the day the policy-function ownership bug was found (see lessons learned). The audit log made the cause visible: `getFunction` denied on the masking functions.
- **% overdue by product:** the rise in the last months is cohort maturation (recent charges are still within their payment window, so some late ones have not been paid yet), not a portfolio getting worse.
- **Compute usage** is shown in DBU per product. The free tier is not billed, so no currency values are shown.

The dashboard definition is versioned in [`painel/governanca_lakehouse.lvdash.json`](painel/governanca_lakehouse.lvdash.json) (import it in Databricks via *Dashboards → Import*), and the dataset queries are also in [`painel/consultas_dashboard.sql`](painel/consultas_dashboard.sql).

### Lessons learned

- **Ownership must be consistent along the whole chain.** Masks and row filters run with the rights of the *function owner*. When the policy functions were still owned by a person who later left the engineering group, the row filter failed for everyone. Fix: policy functions are owned by the same group as the tables.
- **The pipeline is also subject to masks.** If the identity that builds Silver cannot see unmasked data, it writes masked values into the next layer. Hence the dedicated pipeline identity.
- **Group membership changes are not instant.** In this workspace they took from ~2 to ~40 minutes to apply to `is_account_group_member()`.
- **A published dashboard can bypass column masks.** By default, a published AI/BI dashboard runs its queries with the *publisher's* credentials. The masks were evaluated as the publisher, who is allowed to see personal data, so every viewer would have seen full e-mail addresses. Fix: the e-mail is masked inside the dataset query itself, so the result is safe whoever runs it. The alternative is publishing with each viewer's own permissions.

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
| `08_conferir_tabelas_sistema` | Checks that the system tables (audit, lineage, billing, query history) have data |
| `09_painel_governanca` | Builds the `painel` schema used by the dashboard |
| `99_apagar_dados` | Drops the catalog to start over (requires confirmation) |

Before `06_governanca`, create the six groups listed above. System tables can take a day to fill in a new workspace, so run `08` and `09` the day after. Then import the dashboard from `painel/`. Code comments are in Portuguese; this README is in English.

## Limitations

- **Free Edition:** a single user plays every role by joining and leaving groups; there is no account console, SSO or SCIM sync. In a company, groups would come from the identity provider (e.g. Microsoft Entra ID) and the pipeline would run as a service principal.
- **No cost data:** `system.billing.usage` exists in the free tier, but only as DBU consumption; nothing is billed. The dashboard shows DBU per product and no cost figures are invented. Cost per team (showback) is also not possible because a single user runs everything; in a company, usage would be attributed with tags per job or warehouse.
- **Full refresh:** Silver and Gold are rebuilt on each run, which is fine at this volume. At scale, they would be incremental with `MERGE`.

## Roadmap

- [x] Governance dashboard: documentation and classification coverage, access, lineage, default-rate KPI, usage
- [ ] Orchestrate the notebooks as a Databricks Job
- [ ] Deploy with Databricks Asset Bundles and CI
- [ ] Customer history (SCD type 2)
