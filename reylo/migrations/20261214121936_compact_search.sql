-- Keep only candidate row IDs. read-events verifies each literal against the original event.
drop trigger index_activity;
drop table search;
create virtual table search using fts5(body, thread, type, content='', columnsize=0, detail=none, tokenize='trigram');
create trigger index_activity after insert on events
when new.thread <> ''
begin
  insert into search(rowid, thread, type, body) values (new.seq, new.thread, new.type,
    case when new.type in ('message', 'turn.completed', 'thread.error') then coalesce(
      json_extract(new.data, '$.text'), json_extract(new.data, '$.result'),
      json_extract(new.data, '$.error'), json_extract(new.data, '$.message')
    ) end);
end;

insert into search(rowid, thread, type, body)
select seq, thread, type,
       case when type in ('message', 'turn.completed', 'thread.error') then coalesce(
         json_extract(data, '$.text'), json_extract(data, '$.result'),
         json_extract(data, '$.error'), json_extract(data, '$.message')
       ) end
from events where thread <> '';
