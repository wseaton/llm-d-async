---
pr: TBD
url: https://github.com/llm-d/llm-d-async/pull/TBD
author: TBD
date: 2026-12-09
---
The `sql` transport can wake result readers with Postgres `LISTEN`/`NOTIFY` instead of making them wait for the next poll. Set `notify_results: true` in the processor's transport config to send one notification per result route in each result transaction, and `ListenForResults: true` in the `producer-sql` `Config` to wake `GetResults` and `ReceiveResults` on it. Both are off by default, need no schema change, and work with older releases on the other side by polling. Listening needs a direct session connection, not a transaction-mode pooler. The channel name and payload are documented for consumers in other languages in docs/transports.md.
