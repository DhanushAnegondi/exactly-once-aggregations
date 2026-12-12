select run_id, day, end_offsets, windows_batch, windows_stream, corrected, bugs, finished_at from ops.recon_run order by finished_at;
select run_id, kind, count(*) from ops.recon_diff group by 1, 2 order by 1, 2;
select source, count(*) from serve.agg_1m where window_start < '2026-12-12 10:55:00+00' group by 1 order by 1;
select name, state, severity, raised_at, labels, message from ops.alert where name in ('restatement', 'recon_bug') order by raised_at;
