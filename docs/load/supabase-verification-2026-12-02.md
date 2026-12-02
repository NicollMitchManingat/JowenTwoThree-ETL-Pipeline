# Verified Supabase historical load

Issue: [#38](https://github.com/NicollMitchManingat/JowenTwoThree-ETL-Pipeline/issues/38).

On December 2, 2026, the user explicitly approved transferring the completed POS reporting history for August 20 through December 1, 2026, plus the current inventory snapshot, to Supabase project `zdknsnxbnmtmaqehbquk`.

The complete pipeline succeeded using the independent restricted warehouse loader over TLS. Source reads remained read-only; the POS application and operational records were not modified.

| Dataset | Source rows | Accepted | Excluded | Rejected |
| --- | ---: | ---: | ---: | ---: |
| Transactions | 4,002 | 4,002 | 0 | 0 |
| Refunds | 4 | 4 | 0 | 0 |
| Customer traffic | 4,002 | 4,002 | 0 | 0 |
| Inventory | 99 | 97 | 2 inactive | 0 |

The target contains 105 date dimension rows, 104 daily sales summaries, 104 daily traffic summaries, and one current inventory summary. The extra dimension date represents the actual December 2 inventory observation; historical inventory balances were not invented.

Independent source SQL and target SQL reconciled exactly:

- Paid sales: **2,676,232.88**
- Refunds: **719.00**
- Net revenue: **2,675,513.88**
- Paid orders: **4,002**
- Recorded customers: **10,214**
- Active inventory items: **97**, including **2** low-stock and **5** out-of-stock items

Every approved silver reporting value also matched the stored target rows. Each source table satisfied `read = accepted + excluded + rejected`. The first load wrote four per-table `SUCCESS` audit records and one success-ledger entry. Replaying the exact manifest returned `SKIPPED`, processed zero reporting rows, wrote four skipped-attempt audit records and retained exactly one success-ledger entry.

Local immutable evidence (gitignored):

- Completion: `data/handover/Pipeline_20261202_064552_37286df9e5fa/completion.json`
- Bronze: `data/bronze/Run_20261202_064553_04ec282a7161/manifest.json`
- Silver: `data/silver/Transform_20261202_064556_44fc0de821cb/manifest.json`
- Successful load: `Load_20261202_064557_e2ebba798e27`
- Replay: `Load_20261202_064942_ed97a6e24a66`
- Independent verification: `data/verification/hosted_load_verified.json`

The source snapshot was captured at **14:45:52 Philippine time on December 2, 2026**. These are recorded results for that run, not fixed expectations for future changing source data. No credential files or record-level source exports are part of this evidence document.

Security verification confirmed nine RLS-enabled private warehouse tables, no API-role schema access, independent restricted loader credentials, and separate local demo/test targets. The live database-size guard uses an explicit operator budget and reserve, rather than claiming to measure physical free disk. Local rollback/replay/stale-run tests provide additional implementation evidence.
