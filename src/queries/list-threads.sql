-- Keep the active branch separate so SQLite can skip ended threads via threads_active.
with cursor as (select cast(:before as text) as value),
page as not materialized (
  select *, cast(:host as text) as target, cast(:status as text) as requested
  from threads
  where (created, id) < (
      select created, id from threads where id = (select value from cursor)
      union all select 9223372036854775807, '' where (select value from cursor) = ''
    )
    and id glob :scope and instr(id, :prefix) = 1
    and json_extract(details, '$.host') glob :hosts
    and (target = '' or json_extract(details, '$.host') = target)
    and json_extract(details, '$.agent.harness') glob :harness
)
select details, created, id from page where requested = 'active' and status = 'active'
union all
select details, created, id from page where requested <> 'active' and (requested = 'all' or status = requested)
order by created desc, id desc limit :size;
