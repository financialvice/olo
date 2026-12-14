insert into events (key, t, type, data, thread, source)
values (:key, :t, :type, :data, :thread, :source)
on conflict (key) do nothing
returning seq;
