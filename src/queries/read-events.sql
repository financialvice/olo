-- Sampled trigrams and LIKE narrow the candidates. Always verify the full prefix, type and text.
-- Workers caps LIKE and GLOB at 50 bytes, enough for 12 Unicode code points plus two wildcards.
with input as (
  select cast(:after as integer) as cursor
), matches as (
  select seq from events
  where cast(:scan as integer) = 1 and seq > (select cursor from input)
  union all
  select rowid as seq from search
  where search match :phrase and rowid > (select cursor from input)
), page as (
  select seq, case when data = 'null' then 1048576 else length(cast(data as blob)) end as bytes
  from matches cross join events using(seq)
  where instr(thread, :prefix) = 1 and type in (select value from json_each(:types))
    and (cast(:filter as integer) = 0 or (data like :pattern and instr(lower(case
      when thread = '' then data
      when type in ('message', 'turn.completed', 'thread.error') then coalesce(
        json_extract(data, '$.text'), json_extract(data, '$.result'),
        json_extract(data, '$.error'), json_extract(data, '$.message'))
    end), lower(:term)) > 0))
  order by seq limit :size
), totals as (
  select seq, count(*) over () as hits, sum(bytes) over (order by seq) - bytes as offset from page
)
select seq, thread, source, t, type, data, hits
from totals join events using (seq) where offset < 1048576 order by seq;
