alter table events add column thread text not null default '';
alter table events add column source integer;
create virtual table search using fts5(body, content='', tokenize='trigram');
create table threads (
  id text primary key,
  created integer not null,
  status text not null,
  details text not null
);
create index threads_created on threads (created desc, id desc);
create trigger index_activity after insert on events
when new.thread <> '' and new.type in ('message', 'turn.completed', 'thread.error')
begin
  insert into search(rowid, body) values (new.seq, coalesce(
    json_extract(new.data, '$.text'), json_extract(new.data, '$.result'),
    json_extract(new.data, '$.error'), json_extract(new.data, '$.message')
  ));
end;
