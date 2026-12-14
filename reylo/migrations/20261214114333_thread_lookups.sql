create index threads_active on threads (created desc, id desc) where status = 'active';
create index threads_active_id on threads (id) where status = 'active';
create index threads_host on threads (json_extract(details, '$.host'));
