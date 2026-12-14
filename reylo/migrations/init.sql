-- Adopt the event log of threads created before Reylo.
create table if not exists events (
  seq integer primary key autoincrement,
  t integer, type text, data text, key text
);
alter table events rename to previous_events;

create table events (
  seq integer primary key autoincrement,
  t integer not null,
  type text not null,
  data text not null,
  key text
);
insert into events (seq, t, type, data, key)
select seq, t, type, data, key from previous_events;
drop table previous_events;
create unique index events_key on events (key);
