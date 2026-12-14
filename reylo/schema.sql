create table events (
  seq integer primary key autoincrement,
  t integer not null,
  type text not null,
  data text not null,
  key text,
  thread text not null default '',
  source integer
);
create unique index events_key on events (key);
create index events_messages on events (seq) where type = 'message';

create table threads (
  id text primary key,
  created integer not null,
  status text not null,
  details text not null
);
create index threads_created on threads (created desc, id desc);
create index threads_active on threads (created desc, id desc) where status = 'active';
create index threads_active_id on threads (id) where status = 'active';
create index threads_host on threads (json_extract(details, '$.host'));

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
