insert into threads (id, created, status, details)
values (:id, :created, :status, :details)
on conflict (id) do update set status = excluded.status, details = excluded.details;
