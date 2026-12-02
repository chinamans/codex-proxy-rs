create table session_proxy_pool_settings (
    singleton boolean primary key default true check (singleton),
    enabled boolean not null default false,
    binding_strategy text not null default 'account_first' check (binding_strategy in ('account_first', 'session_first')),
    max_sessions_per_proxy integer not null default 10 check (max_sessions_per_proxy between 1 and 10000),
    idle_ttl_minutes integer not null default 30 check (idle_ttl_minutes between 1 and 10080),
    revision bigint not null default 1 check (revision > 0)
);
insert into session_proxy_pool_settings(singleton) values (true);

create table session_proxy_pool_members (
    proxy_id text primary key references outbound_proxies(id) on delete cascade
);

-- 从代理管理页删除成员同样改变池配置，拒绝用旧页面覆盖新成员集
create function session_proxy_pool_before_proxy_delete() returns trigger language plpgsql as $$
begin
    if exists(select 1 from session_proxy_pool_members where proxy_id = old.id) then
        update session_proxy_pool_settings set revision = revision + 1 where singleton;
    end if;
    return old;
end
$$;
create trigger session_proxy_pool_proxy_deleted before delete on outbound_proxies
    for each row execute function session_proxy_pool_before_proxy_delete();
