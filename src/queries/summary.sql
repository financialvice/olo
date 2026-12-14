select t as updated,
       (select t from events order by seq limit 1) as created,
       (select substr(cast(json_extract(data, '$.text') as text), 1, 160)
        from events where type = 'message' order by seq limit 1) as title
from events order by seq desc limit 1;
