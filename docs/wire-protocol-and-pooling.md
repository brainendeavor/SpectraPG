# PGv3 Wire Protocol & Global Prepared Statement Pooling

## Transaction Multiplexing (`ReadyForQuery` State Machine)

`SpectraPG` tracks the PostgreSQL transaction state via the 6-byte `ReadyForQuery ('Z')` backend frame:
- `'I'` (`TxState::Idle`): The transaction or query batch has completed. `SpectraPG` immediately checks the physical `BackendConn` back into the idle pool so other waiting clients can use it.
- `'T'` (`TxState::InTransaction`) / `'E'` (`TxState::FailedTransaction`): The backend remains pinned to the client until `COMMIT` or `ROLLBACK` returns the backend to `'I'`. If the client disconnects unexpectedly while in `'T'` or `'E'`, `SpectraPG` automatically issues a `ROLLBACK` before recycling the backend connection.

## Global Prepared Statement Remapper (`SPECTRA_P_<hash>`)

In traditional connection poolers, protocol-level prepared statements (`Parse` / `Bind`) either fail when multiplexed across backends or require per-backend re-parsing from every client.

`SpectraPG` solves this transparently:
1. When a client sends `Parse(stmt_name, query, param_oids)`, `spectrapg-protocol::compute_statement_hash` normalizes the SQL text (collapsing whitespace and stripping `/* ... */` comments) and hashes `(normalized_sql, param_oids)` into `SPECTRA_P_<16_hex>`.
2. `spectrapg-pool` maps the client's virtual `stmt_name` (whether named like `"s1"` from `tokio-postgres`'s `prepare_cached` or unnamed `""`) to `SPECTRA_P_<hash>`.
3. Each physical `BackendConn` tracks the set of `SPECTRA_P_<hash>` statements already prepared on that specific PostgreSQL backend process:
   - **Backend Cache Hit:** If the checked-out backend already has `SPECTRA_P_<hash>` prepared, `SpectraPG` skips sending `Parse` to PostgreSQL and rewrites `Bind` to reference `SPECTRA_P_<hash>` directly.
   - **Backend Cache Miss:** If a transaction checks out a backend that has not yet prepared `SPECTRA_P_<hash>`, `SpectraPG` transparently pipelines `Parse(SPECTRA_P_<hash>)` ahead of `Bind` and strips the synthetic `ParseComplete ('1')` frame from the backend response.
4. When a client sends `Close('S', stmt_name)`, `SpectraPG` removes the virtual mapping from that client session and replies `CloseComplete ('3')` while keeping `SPECTRA_P_<hash>` cached on the backend for other clients.
