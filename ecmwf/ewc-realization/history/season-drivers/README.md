# Season drivers: the long-term realization, as it was run

These scripts each drove one season (or one channel append) of the long-term
EA/SW-IO realization on EWC, mostly in August and September 2026. All of them
have finished. They are kept as a record of what was run and in what order,
not as tools to run again.

- Each one `cd`s to `ecmwf/ewc-realization/` (two levels up) and calls the
  reusable scripts there: `build_corpus.py`, `run_corpus_supervised.sh`,
  `mirror_ceph_to_source_coop.py`, `append_channels.py`.
- A few lines still name the EWC VM layout of the time
  (`/var/lib/nishadhka/...`, `../.env`). Read those as `$P` and this folder's
  `.env`.
- To run a new season, start from `../../run_all_seasons.sh` and
  `../../run_corpus_supervised.sh`. The steps are in
  [`../../02_LONG_TERM_REALIZATION.md`](../../02_LONG_TERM_REALIZATION.md).
