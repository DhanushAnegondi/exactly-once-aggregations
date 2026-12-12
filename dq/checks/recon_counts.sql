with diffs as (
  select run_id,
         count(*) filter (where kind in ('missing_in_stream', 'stream_behind')) as corrected,
         count(*) filter (where kind not in ('missing_in_stream', 'stream_behind')) as bugs
  from ops.recon_diff
  group by run_id
)
select 'recon_counts' as rule_id, r.run_id, r.corrected, coalesce(d.corrected, 0) as diff_corrected,
       r.bugs, coalesce(d.bugs, 0) as diff_bugs
from ops.recon_run r
left join diffs d on d.run_id = r.run_id
where r.corrected <> coalesce(d.corrected, 0) or r.bugs <> coalesce(d.bugs, 0)
order by r.run_id
